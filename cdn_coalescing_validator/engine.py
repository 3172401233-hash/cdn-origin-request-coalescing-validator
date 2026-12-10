"""Strict single-flight engine with subscriber isolation and bounded resources."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .bounded import ByteBudget, CapacityExceeded, WaiterRegistry
from .cache import VersionedCache
from .clock import VirtualClock
from .model import (
    Config,
    ErrorCode,
    OriginFailure,
    OriginResponse,
    Outcome,
    OutcomeStatus,
    Request,
    RequestKey,
    percentile,
)
from .origin import DeterministicOrigin, OriginCall


@dataclass
class Subscription:
    request: Request
    outcome: Optional[Outcome] = None
    group_id: Optional[str] = None
    active: bool = True

    @property
    def request_id(self) -> str:
        return self.request.request_id


@dataclass
class Group:
    group_id: str
    key: RequestKey
    created_at_ms: int
    subscribers: Dict[str, Subscription] = field(default_factory=dict)
    origin_call: Optional[OriginCall] = None
    completed: bool = False


@dataclass
class EngineStats:
    requests: int = 0
    cache_hits: int = 0
    coalesced_joins: int = 0
    groups_created: int = 0
    groups_completed: int = 0
    failure_groups: int = 0
    delivered: int = 0
    failed: int = 0
    cancelled: int = 0
    rejected: int = 0
    cache_capacity_rejections: int = 0
    cache_hit_latencies_ms: List[float] = field(default_factory=list)
    origin_latencies_ms: List[float] = field(default_factory=list)
    rejections: List[Dict[str, Any]] = field(default_factory=list)
    violations: List[Dict[str, Any]] = field(default_factory=list)
    audit: List[Dict[str, Any]] = field(default_factory=list)


class CoalescingEngine:
    def __init__(
        self,
        origin: DeterministicOrigin,
        config: Optional[Config] = None,
        clock: Optional[VirtualClock] = None,
        cache: Optional[VersionedCache] = None,
    ):
        self.config = config or Config()
        self.origin = origin
        self.clock = clock or VirtualClock()
        self.cache = cache or VersionedCache(self.config)
        self.waiters = WaiterRegistry.create(
            self.config.max_waiters_per_group,
            self.config.max_total_waiters,
        )
        self.shared_budget = ByteBudget(
            self.config.max_shared_response_bytes,
            "shared_response_bytes",
        )
        self.groups: Dict[str, Group] = {}
        self.subscriptions: Dict[str, Subscription] = {}
        self.deliveries: List[Outcome] = []
        self.stats = EngineStats()

    @property
    def now_ms(self) -> int:
        return self.clock.now_ms

    def advance_to(self, target_ms: int) -> int:
        return self.clock.advance_to(target_ms)

    def _audit(self, event: str, **details: Any) -> None:
        record = {"at_ms": self.clock.now_ms, "event": event}
        record.update(details)
        self.stats.audit.append(record)

    def _hit_latency_ms(self) -> float:
        return self.config.hit_base_latency_ms + self.config.hit_coalescer_overhead_ms

    def submit(self, request: Request) -> Subscription:
        self.clock.advance_to(request.arrived_at_ms)
        self.stats.requests += 1
        existing = self.subscriptions.get(request.request_id)
        if existing is not None:
            return existing

        cached = self.cache.lookup(request.key, request.arrived_at_ms)
        if cached is not None:
            latency = self._hit_latency_ms()
            outcome = Outcome(
                request_id=request.request_id,
                status=OutcomeStatus.CACHE_HIT,
                latency_ms=latency,
                response=cached,
                served_by="cache",
                region=request.region,
            )
            subscription = Subscription(request=request, outcome=outcome, active=False)
            self.subscriptions[request.request_id] = subscription
            self.stats.cache_hits += 1
            self.stats.cache_hit_latencies_ms.append(latency)
            self.deliveries.append(outcome)
            self._audit(
                "cache_hit",
                request_id=request.request_id,
                region=request.region,
                key_digest=request.key.digest(),
                version=request.key.version.canonical,
                range=request.key.range_spec.canonical,
            )
            return subscription

        group_id = request.key.digest()
        try:
            if group_id in self.groups:
                self.waiters.add(group_id)
            else:
                if len(self.groups) >= self.config.max_active_groups:
                    raise CapacityExceeded(
                        "active_groups", len(self.groups) + 1,
                        self.config.max_active_groups,
                    )
                self.waiters.add(group_id)
                group = Group(
                    group_id=group_id,
                    key=request.key,
                    created_at_ms=request.arrived_at_ms,
                )
                self.groups[group_id] = group
                self.stats.groups_created += 1
        except CapacityExceeded as exc:
            outcome = Outcome(
                request_id=request.request_id,
                status=OutcomeStatus.REJECTED,
                latency_ms=0.0,
                error_code=ErrorCode.CAPACITY,
                error_message=str(exc),
                region=request.region,
            )
            subscription = Subscription(request=request, outcome=outcome, active=False)
            self.subscriptions[request.request_id] = subscription
            self.stats.rejected += 1
            self.stats.rejections.append(
                {"request_id": request.request_id, "error": str(exc)}
            )
            self.deliveries.append(outcome)
            self._audit("rejected", request_id=request.request_id, error=str(exc))
            return subscription

        subscription = Subscription(
            request=request,
            group_id=group_id,
            active=True,
        )
        self.subscriptions[request.request_id] = subscription
        group = self.groups[group_id]
        group.subscribers[request.request_id] = subscription

        if group.origin_call is None:
            self._start_origin(group, request)
            self._audit(
                "group_created",
                group_id=group_id,
                request_id=request.request_id,
                region=request.region,
                key=list(request.key.identity()),
            )
        else:
            self.stats.coalesced_joins += 1
            self._audit(
                "coalesced_join",
                group_id=group_id,
                request_id=request.request_id,
                region=request.region,
                waiters=len(group.subscribers),
            )
        return subscription

    def cancel(self, request_id: str, now_ms: Optional[int] = None) -> bool:
        if now_ms is not None:
            self.clock.advance_to(now_ms)
        subscription = self.subscriptions.get(request_id)
        if subscription is None or not subscription.active:
            return False

        subscription.active = False
        subscription.outcome = Outcome(
            request_id=request_id,
            status=OutcomeStatus.CANCELLED,
            latency_ms=max(0, self.clock.now_ms - subscription.request.arrived_at_ms),
            error_code=ErrorCode.CANCELLED,
            error_message="client canceled only this subscriber",
            group_id=subscription.group_id,
            served_by="client",
            region=subscription.request.region,
        )
        self.deliveries.append(subscription.outcome)
        self.stats.cancelled += 1

        group_id = subscription.group_id
        group = self.groups.get(group_id or "")
        if group is not None:
            group.subscribers.pop(request_id, None)
            self.waiters.remove(group.group_id)
            self._audit(
                "subscriber_canceled",
                request_id=request_id,
                group_id=group.group_id,
                remaining=len(group.subscribers),
            )
            if not group.subscribers:
                if (
                    self.config.abort_empty_origin_groups
                    and group.origin_call is not None
                    and not group.origin_call.finished
                ):
                    self.origin.cancel_call(group.origin_call)
                self.groups.pop(group.group_id, None)
                self._audit("group_removed_after_last_cancel", group_id=group.group_id)
        return True

    def _start_origin(self, group: Group, requester: Request) -> None:
        call = self.origin.begin(
            group.key,
            now_ms=self.clock.now_ms,
            group_id=group.group_id,
            region=requester.region,
        )
        group.origin_call = call
        self.clock.schedule_at(
            call.complete_at_ms,
            lambda: self._finish_call(call),
        )

    def _validate_response(
        self, key: RequestKey, response: OriginResponse
    ) -> Optional[OriginFailure]:
        if key.version.sequence != 0 and response.version.sequence != key.version.sequence:
            return OriginFailure(
                ErrorCode.VERSION_MISMATCH,
                f"key wants {key.version.canonical}, response is {response.version.canonical}",
                retryable=False,
            )
        expected_range = key.range_spec.canonical
        actual_range = (
            response.requested_range.canonical
            if response.requested_range is not None
            else "full"
        )
        if expected_range != actual_range:
            return OriginFailure(
                ErrorCode.RANGE_MISMATCH,
                f"key range {expected_range} cannot share response range {actual_range}",
                retryable=False,
            )
        if expected_range == "full" and response.status not in (200, 304):
            return OriginFailure(
                ErrorCode.RANGE_MISMATCH,
                f"full key received status {response.status}",
                retryable=False,
            )
        if expected_range != "full" and response.status != 206:
            return OriginFailure(
                ErrorCode.RANGE_MISMATCH,
                f"range key received status {response.status}",
                retryable=False,
            )
        return None

    def _finish_call(self, call: OriginCall) -> None:
        if call.canceled:
            return
        try:
            response = self.origin.complete(call)
        except OriginFailure as exc:
            if call.canceled:
                return
            group = self.groups.get(call.group_id)
            if group is not None:
                self._terminate_failure(group, exc, call)
            return

        group = self.groups.get(call.group_id)
        if group is None:
            return

        validation_error = self._validate_response(group.key, response)
        if validation_error is not None:
            self.stats.violations.append(
                {
                    "code": validation_error.code,
                    "group_id": group.group_id,
                    "message": str(validation_error),
                }
            )
            call.query.status = "invalid"
            self._terminate_failure(group, validation_error, call)
            return

        try:
            self.shared_budget.charge(response.byte_count)
        except CapacityExceeded as exc:
            self.stats.violations.append(
                {"code": ErrorCode.SHARED_MEMORY_LIMIT, "group_id": group.group_id}
            )
            self._terminate_failure(
                group,
                OriginFailure(
                    ErrorCode.SHARED_MEMORY_LIMIT, str(exc), retryable=False
                ),
                call,
            )
            return

        try:
            self.cache.put(group.key, response, self.clock.now_ms)
        except CapacityExceeded:
            self.stats.cache_capacity_rejections += 1

        subscribers = list(group.subscribers.values())
        for subscription in subscribers:
            latency_ms = float(
                max(0, self.clock.now_ms - subscription.request.arrived_at_ms)
            )
            outcome = Outcome(
                request_id=subscription.request.request_id,
                status=OutcomeStatus.DELIVERED,
                latency_ms=latency_ms,
                response=response,
                group_id=group.group_id,
                origin_query_id=call.query.query_id,
                served_by="origin-coalesced" if len(subscribers) > 1 else "origin",
                region=subscription.request.region,
            )
            subscription.outcome = outcome
            subscription.active = False
            self.deliveries.append(outcome)
            self.stats.delivered += 1
            self.stats.origin_latencies_ms.append(latency_ms)

        for _ in subscribers:
            self.waiters.remove(group.group_id)
        group.completed = True
        self.groups.pop(group.group_id, None)
        self.stats.groups_completed += 1
        self.shared_budget.release(response.byte_count)
        self._audit(
            "group_delivered",
            group_id=group.group_id,
            query_id=call.query.query_id,
            waiters=len(subscribers),
            bytes=response.byte_count,
            version=response.version.canonical,
            range=group.key.range_spec.canonical,
        )

    def _terminate_failure(
        self,
        group: Group,
        error: OriginFailure,
        call: Optional[OriginCall] = None,
    ) -> None:
        if call is not None and not call.finished:
            call.finished = True
            call.query.finished_at_ms = self.clock.now_ms
            call.query.status = "failed"
        subscribers = list(group.subscribers.values())
        for subscription in subscribers:
            outcome = Outcome(
                request_id=subscription.request.request_id,
                status=OutcomeStatus.FAILED,
                latency_ms=float(
                    max(0, self.clock.now_ms - subscription.request.arrived_at_ms)
                ),
                error_code=error.code,
                error_message=str(error),
                group_id=group.group_id,
                origin_query_id=call.query.query_id if call else None,
                served_by="origin",
                region=subscription.request.region,
            )
            subscription.outcome = outcome
            subscription.active = False
            self.deliveries.append(outcome)
            self.stats.failed += 1

        for _ in subscribers:
            self.waiters.remove(group.group_id)
        self.groups.pop(group.group_id, None)
        self.stats.failure_groups += 1
        self._audit(
            "group_failed",
            group_id=group.group_id,
            error_code=error.code,
            waiters=len(subscribers),
        )

    def cache_hit_p99_ms(self) -> float:
        return percentile(self.stats.cache_hit_latencies_ms, 0.99)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "requests": self.stats.requests,
            "cache_hits": self.stats.cache_hits,
            "coalesced_joins": self.stats.coalesced_joins,
            "groups_created": self.stats.groups_created,
            "groups_completed": self.stats.groups_completed,
            "failure_groups": self.stats.failure_groups,
            "delivered": self.stats.delivered,
            "failed": self.stats.failed,
            "cancelled": self.stats.cancelled,
            "rejected": self.stats.rejected,
            "cache_capacity_rejections": self.stats.cache_capacity_rejections,
            "active_groups": len(self.groups),
            "pending_subscriptions": sum(
                1 for subscription in self.subscriptions.values() if subscription.active
            ),
            "cache_hit_p99_ms": round(self.cache_hit_p99_ms(), 4),
            "waiters": self.waiters.snapshot(),
            "shared_response_memory": self.shared_budget.snapshot(),
            "cache": self.cache.snapshot(),
            "origin": self.origin.counts(),
            "violations": list(self.stats.violations),
        }
