"""Deterministic origin with versions, ranges, conditions, latency and outages."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional

from .model import (
    ErrorCode,
    ObjectVersion,
    OriginFailure,
    OriginQueryRecord,
    OriginResponse,
    RequestKey,
)


@dataclass
class OriginCall:
    call_id: str
    group_id: str
    query: OriginQueryRecord
    key: RequestKey
    started_at_ms: int
    complete_at_ms: int
    will_fail: bool
    error_code: Optional[str] = None
    error_message: str = ""
    version: Optional[ObjectVersion] = None
    canceled: bool = False
    finished: bool = False


class DeterministicOrigin:
    def __init__(
        self,
        *,
        latency_ms: int = 120,
        failure_delay_ms: int = 80,
    ):
        self.latency_ms = latency_ms
        self.failure_delay_ms = failure_delay_ms
        self.healthy = True
        self.down_until_ms = -1
        self.versions: Dict[str, Dict[str, ObjectVersion]] = {}
        self.current_sequence: Dict[str, int] = {}
        self.queries: List[OriginQueryRecord] = []
        self.calls: Dict[str, OriginCall] = {}
        self._query_sequence = 0

    def seed_object(
        self,
        resource: str,
        version_id: str,
        sequence: int,
        data: Optional[bytes] = None,
        etag: Optional[str] = None,
        last_modified: str = "2026-12-10T00:00:00Z",
    ) -> ObjectVersion:
        if data is None:
            data = (f"{version_id}:".encode("utf-8") + b"0123456789" * 256)
        if etag is None:
            etag = f'"{version_id}-{len(data)}-{sequence}"'
        version = ObjectVersion(
            version_id=version_id,
            sequence=sequence,
            etag=etag,
            data=bytes(data),
            last_modified=last_modified,
        )
        self.versions.setdefault(resource, {})[version_id] = version
        self.current_sequence[resource] = max(
            self.current_sequence.get(resource, 0), sequence
        )
        return version

    def publish_version(
        self,
        resource: str,
        version_id: str,
        sequence: int,
        data: Optional[bytes] = None,
        etag: Optional[str] = None,
    ) -> ObjectVersion:
        return self.seed_object(resource, version_id, sequence, data, etag)

    def set_latency(self, latency_ms: int) -> None:
        if latency_ms < 0:
            raise ValueError("latency must be non-negative")
        self.latency_ms = latency_ms

    def set_down_until(self, until_ms: int) -> None:
        self.healthy = False
        self.down_until_ms = until_ms

    def recover(self, now_ms: int, *, latency_ms: Optional[int] = None) -> None:
        self.healthy = True
        self.down_until_ms = -1
        if latency_ms is not None:
            self.latency_ms = latency_ms

    def is_down_at(self, now_ms: int) -> bool:
        return not self.healthy or now_ms < self.down_until_ms

    def _resolve_version(self, key: RequestKey) -> ObjectVersion:
        resource_versions = self.versions.get(key.resource_key)
        if not resource_versions:
            raise OriginFailure(
                ErrorCode.ORIGIN_UNAVAILABLE,
                f"origin has no object for {key.resource_key}",
                retryable=False,
            )
        if key.version.version_id != "__unknown__":
            version = resource_versions.get(key.version.version_id)
            if version is None:
                raise OriginFailure(
                    ErrorCode.VERSION_MISMATCH,
                    f"origin lacks requested version {key.version.version_id}",
                    retryable=False,
                )
            return version
        current = self.current_sequence.get(key.resource_key, 0)
        candidates = [
            version
            for version in resource_versions.values()
            if version.sequence == current
        ]
        if not candidates:
            raise OriginFailure(
                ErrorCode.VERSION_MISMATCH,
                "no current origin version",
                retryable=False,
            )
        return sorted(candidates, key=lambda item: item.sequence)[-1]

    def begin(
        self,
        key: RequestKey,
        *,
        now_ms: int,
        group_id: str,
        region: str,
        attempt: int = 1,
    ) -> OriginCall:
        self._query_sequence += 1
        query_id = f"oq-{self._query_sequence:04d}"
        query = OriginQueryRecord(
            query_id=query_id,
            group_id=group_id,
            key_digest=key.digest(),
            identity=key.identity(),
            region=region,
            started_at_ms=now_ms,
            attempt=attempt,
        )
        self.queries.append(query)

        down = self.is_down_at(now_ms)
        try:
            version = None if down else self._resolve_version(key)
        except OriginFailure as exc:
            query.status = "failed"
            query.finished_at_ms = now_ms
            call = OriginCall(
                call_id=query_id,
                group_id=group_id,
                query=query,
                key=key,
                started_at_ms=now_ms,
                complete_at_ms=now_ms,
                will_fail=True,
                error_code=exc.code,
                error_message=str(exc),
            )
            self.calls[query_id] = call
            return call

        if down:
            call = OriginCall(
                call_id=query_id,
                group_id=group_id,
                query=query,
                key=key,
                started_at_ms=now_ms,
                complete_at_ms=now_ms + self.failure_delay_ms,
                will_fail=True,
                error_code=ErrorCode.ORIGIN_UNAVAILABLE,
                error_message="origin is unavailable",
            )
        else:
            call = OriginCall(
                call_id=query_id,
                group_id=group_id,
                query=query,
                key=key,
                started_at_ms=now_ms,
                complete_at_ms=now_ms + self.latency_ms,
                will_fail=False,
                version=version,
            )
        self.calls[query_id] = call
        return call

    def cancel_call(self, call: OriginCall) -> None:
        if call.finished:
            return
        call.canceled = True
        call.query.canceled = True
        call.query.status = "canceled"
        call.query.finished_at_ms = call.complete_at_ms

    def complete(self, call: OriginCall) -> OriginResponse:
        call.finished = True
        call.query.finished_at_ms = call.complete_at_ms
        if call.canceled:
            call.query.status = "canceled"
            raise OriginFailure(
                ErrorCode.CANCELLED,
                "origin call canceled",
                retryable=False,
            )
        if call.will_fail:
            call.query.status = "failed"
            raise OriginFailure(
                call.error_code or ErrorCode.ORIGIN_UNAVAILABLE,
                call.error_message or "origin failure",
            )
        assert call.version is not None
        response = call.version.response_for(call.key)
        call.query.status = "success"
        call.query.bytes_received = response.byte_count
        return response

    def counts(self) -> Dict[str, int]:
        result = {"total": len(self.queries), "success": 0, "failed": 0, "canceled": 0}
        for query in self.queries:
            result[query.status] = result.get(query.status, 0) + 1
        return result
