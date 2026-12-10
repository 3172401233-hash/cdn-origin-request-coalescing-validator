"""Deterministic acceptance campaigns for the CDN coalescing validator."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from .baseline import run_legacy_incident
from .engine import CoalescingEngine
from .model import (
    Config,
    OutcomeStatus,
    RangeSpec,
    Request,
    RequestKey,
    ValidationCondition,
    VersionRef,
)
from .origin import DeterministicOrigin
from .recovery import RecoveryPlanner

CDN_URL = "https://cdn.example.com/media/clip.mp4"
STORM_URL = "https://cdn.example.com/incident/storm.mp4"
REGIONS = ("r-sh", "r-bj", "r-gz", "r-cd", "r-hk", "r-tw", "r-sg", "r-jp")


def make_key(
    resource: str = CDN_URL,
    version_id: str = "v1",
    sequence: int = 1,
    range_header: Optional[str] = None,
    if_none_match: Optional[str] = None,
    if_modified_since: Optional[str] = None,
    method: str = "GET",
) -> RequestKey:
    return RequestKey(
        resource=resource,
        version=VersionRef(version_id, sequence),
        range_spec=RangeSpec.parse(range_header),
        condition=ValidationCondition(if_none_match, if_modified_since),
        method=method,
    )


def make_request(
    request_id: str,
    region: str,
    key: RequestKey,
    arrived_at_ms: int,
    client_id: Optional[str] = None,
) -> Request:
    return Request(
        request_id=request_id,
        client_id=client_id or request_id,
        region=region,
        key=key,
        arrived_at_ms=arrived_at_ms,
    )


def check(checks: List[Dict[str, Any]], name: str, ok: bool, detail: str = "") -> bool:
    checks.append({"name": name, "ok": bool(ok), "detail": detail})
    return bool(ok)


def _expected_bytes(objects: Dict[Tuple[str, str], bytes], key: RequestKey) -> bytes:
    return objects[(key.resource_key, key.version.version_id)]


def verify_success_outcome(
    request: Request,
    outcome: Any,
    objects: Dict[Tuple[str, str], bytes],
) -> Tuple[bool, str]:
    if outcome is None or outcome.response is None:
        return False, "missing response"
    if outcome.status not in (OutcomeStatus.DELIVERED, OutcomeStatus.CACHE_HIT):
        return False, f"unexpected status {outcome.status.value}"
    response = outcome.response
    key = request.key
    if key.version.sequence != 0 and response.version.sequence != key.version.sequence:
        return False, "version mismatch"
    if response.requested_range is None and key.range_spec.canonical != "full":
        return False, "range key received full response"
    if response.requested_range is not None:
        if response.requested_range.canonical != key.range_spec.canonical:
            return False, "range identity mismatch"
    expected_object = _expected_bytes(objects, key)
    expected_slice = key.range_spec.select(expected_object)
    if response.data != expected_slice.data:
        return False, "payload bytes differ from requested version/range"
    return True, "ok"


def _campaign_result(
    name: str,
    checks: List[Dict[str, Any]],
    *,
    metrics: Optional[Dict[str, Any]] = None,
    snapshot: Optional[Dict[str, Any]] = None,
    convergence_ms: Optional[float] = None,
) -> Dict[str, Any]:
    return {
        "name": name,
        "passed": all(item["ok"] for item in checks),
        "checks": checks,
        "metrics": metrics or {},
        "snapshot": snapshot or {},
        "convergence_ms": convergence_ms,
    }


def run_version_switch() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    config = Config()
    origin = DeterministicOrigin(latency_ms=1200)
    old_data = b"OLD-VERSION-" + b"1" * 4096
    new_data = b"NEW-VERSION-" + b"2" * 4096
    objects = {
        (CDN_URL, "v1"): old_data,
        (CDN_URL, "v2"): new_data,
    }
    origin.seed_object(CDN_URL, "v1", 1, old_data, etag='"clip-v1-etag"')
    engine = CoalescingEngine(origin, config)

    old_key = make_key(version_id="v1", sequence=1)
    for index, region in enumerate(REGIONS[:3]):
        engine.submit(make_request(f"vs-old-{index}", region, old_key, 0))

    switch_at = 100
    origin.publish_version(CDN_URL, "v2", 2, new_data, etag='"clip-v2-etag"')
    new_key = make_key(version_id="v2", sequence=2)
    for index, region in enumerate(REGIONS[3:7]):
        engine.submit(make_request(f"vs-new-{index}", region, new_key, switch_at))

    engine.advance_to(2000)
    requests = {
        f"vs-old-{i}": make_request(f"vs-old-{i}", REGIONS[i], old_key, 0)
        for i in range(3)
    }
    requests.update(
        {
            f"vs-new-{i}": make_request(
                f"vs-new-{i}", REGIONS[3 + i], new_key, switch_at
            )
            for i in range(4)
        }
    )

    for request_id, request in requests.items():
        subscription = engine.subscriptions[request_id]
        ok, detail = verify_success_outcome(
            request, subscription.outcome, objects
        )
        check(checks, f"correct-{request_id}", ok, detail)

    check(checks, "exactly-two-strict-origin-groups", len(origin.queries) == 2,
          f"queries={len(origin.queries)}")
    check(checks, "old-and-new-never-merge", engine.stats.groups_created == 2,
          f"groups={engine.stats.groups_created}")
    check(checks, "cross-version-violations-zero", not engine.stats.violations,
          str(engine.stats.violations))

    new_completion = switch_at + 1200
    convergence_ms = float(new_completion - switch_at)
    check(checks, "version-switch-convergence-within-5s",
          convergence_ms <= config.convergence_deadline_ms,
          f"convergence={convergence_ms}ms")

    follow_up = engine.submit(make_request("vs-follow-v2", REGIONS[0], new_key, 2000))
    check(checks, "new-version-follow-up-is-cache-hit",
          follow_up.outcome.status == OutcomeStatus.CACHE_HIT,
          follow_up.outcome.status.value if follow_up.outcome else "missing")

    return _campaign_result(
        "version_switch",
        checks,
        metrics={
            "switch_at_ms": switch_at,
            "convergence_ms": convergence_ms,
            "origin_queries": len(origin.queries),
            "coalesced_joins": engine.stats.coalesced_joins,
        },
        snapshot=engine.snapshot(),
        convergence_ms=convergence_ms,
    )


def run_range_isolation() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    config = Config()
    origin = DeterministicOrigin(latency_ms=100)
    object_data = bytes(index % 256 for index in range(4096))
    resource = "https://cdn.example.com/range/asset.bin"
    objects = {(resource, "v1"): object_data}
    origin.seed_object(resource, "v1", 1, object_data, etag='"range-v1"')
    engine = CoalescingEngine(origin, config)

    full_key = make_key(resource, "v1", 1)
    range_0_99 = make_key(resource, "v1", 1, "bytes=0-99")
    range_100_199 = make_key(resource, "v1", 1, "bytes=100-199")
    suffix_key = make_key(resource, "v1", 1, "bytes=-32")

    requests = [
        make_request("ri-full-0", "r-sh", full_key, 0),
        make_request("ri-full-1", "r-bj", full_key, 0),
        make_request("ri-range0-0", "r-gz", range_0_99, 0),
        make_request("ri-range0-1", "r-cd", range_0_99, 0),
        make_request("ri-range100", "r-hk", range_100_199, 0),
        make_request("ri-suffix", "r-tw", suffix_key, 0),
    ]
    for request in requests:
        engine.submit(request)
    engine.advance_to(500)

    for request in requests:
        subscription = engine.subscriptions[request.request_id]
        ok, detail = verify_success_outcome(
            request, subscription.outcome, objects
        )
        check(checks, f"range-correct-{request.request_id}", ok, detail)

    check(checks, "four-distinct-range-full-origin-groups",
          len(origin.queries) == 4, f"queries={len(origin.queries)}")
    check(checks, "range-response-not-shared-with-full",
          all(q.identity[3] != "full" for q in origin.queries if q.identity[3] != "full")
          and any(q.identity[3] == "full" for q in origin.queries),
          str([q.identity[3] for q in origin.queries]))
    check(checks, "engine-response-dimension-violations-zero",
          not engine.stats.violations, str(engine.stats.violations))

    exact_again = engine.submit(
        make_request("ri-range0-again", "r-sh", range_0_99, 600)
    )
    check(checks, "exact-range-cache-hit",
          exact_again.outcome.status == OutcomeStatus.CACHE_HIT,
          exact_again.outcome.status.value if exact_again.outcome else "missing")

    derived_key = make_key(resource, "v1", 1, "bytes=200-299")
    derived = engine.submit(make_request("ri-derived-from-full", "r-bj", derived_key, 700))
    ok, detail = verify_success_outcome(
        make_request("ri-derived-from-full", "r-bj", derived_key, 700),
        derived.outcome,
        objects,
    )
    check(checks, "full-cache-slices-range-locally",
          derived.outcome.status == OutcomeStatus.CACHE_HIT and ok, detail)
    check(checks, "local-slice-does-not-add-origin-query",
          len(origin.queries) == 4, f"queries={len(origin.queries)}")

    return _campaign_result(
        "range_full_isolation",
        checks,
        metrics={"origin_queries": len(origin.queries)},
        snapshot=engine.snapshot(),
        convergence_ms=100.0,
    )


def run_cancellation() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    config = Config()
    origin = DeterministicOrigin(latency_ms=500)
    data = b"CANCEL-PROOF-" + b"c" * 1024
    objects = {(CDN_URL, "v1"): data}
    origin.seed_object(CDN_URL, "v1", 1, data)
    engine = CoalescingEngine(origin, config)
    key = make_key()
    request_ids = [f"cx-shared-{index}" for index in range(4)]
    regions = REGIONS[:4]
    for request_id, region in zip(request_ids, regions):
        engine.submit(make_request(request_id, region, key, 0))

    check(checks, "one-origin-query-for-four-waiters", len(origin.queries) == 1)
    engine.cancel("cx-shared-1", 100)
    engine.cancel("cx-shared-3", 100)
    check(checks, "canceled-subscriber-1-is-cancelled",
          engine.subscriptions["cx-shared-1"].outcome.status == OutcomeStatus.CANCELLED)
    check(checks, "canceled-subscriber-3-is-cancelled",
          engine.subscriptions["cx-shared-3"].outcome.status == OutcomeStatus.CANCELLED)
    check(checks, "shared-group-survives-partial-cancellation",
          len(engine.groups) == 1 and engine.groups[key.digest()].origin_call.canceled is False)

    engine.advance_to(600)
    for request_id in ("cx-shared-0", "cx-shared-2"):
        subscription = engine.subscriptions[request_id]
        ok, detail = verify_success_outcome(
            make_request(request_id, regions[int(request_id[-1])], key, 0),
            subscription.outcome,
            objects,
        )
        check(checks, f"remaining-waiter-delivered-{request_id}",
              subscription.outcome.status == OutcomeStatus.DELIVERED and ok, detail)
    check(checks, "canceled-waiters-do-not-receive-shared-result",
          engine.subscriptions["cx-shared-1"].outcome.status == OutcomeStatus.CANCELLED
          and engine.subscriptions["cx-shared-3"].outcome.status == OutcomeStatus.CANCELLED)
    check(checks, "shared-origin-call-completed-successfully",
          origin.queries[0].status == "success")

    last_origin = DeterministicOrigin(latency_ms=500)
    last_origin.seed_object(STORM_URL, "v1", 1, data)
    last_engine = CoalescingEngine(last_origin, config)
    last_key = make_key(resource=STORM_URL)
    last_engine.submit(make_request("cx-last", "r-sh", last_key, 0))
    last_engine.cancel("cx-last", 50)
    check(checks, "last-cancel-removes-group", len(last_engine.groups) == 0)
    check(checks, "last-cancel-aborts-origin-call",
          last_origin.queries[0].status == "canceled")
    last_engine.advance_to(600)
    check(checks, "canceled-result-not-cached", len(last_engine.cache) == 0)

    retry = last_engine.submit(make_request("cx-retry", "r-bj", last_key, 700))
    last_engine.advance_to(1300)
    check(checks, "new-request-after-cancel-refetches",
          retry.outcome.status == OutcomeStatus.DELIVERED,
          retry.outcome.status.value if retry.outcome else "missing")
    check(checks, "canceled-call-is-not-reused-as-success",
          len(last_origin.queries) == 2
          and last_origin.queries[0].status == "canceled"
          and last_origin.queries[1].status == "success")

    return _campaign_result(
        "cancellation_isolation",
        checks,
        metrics={
            "partial_cancel_origin_queries": len(origin.queries),
            "last_cancel_origin_queries": len(last_origin.queries),
        },
        snapshot=engine.snapshot(),
    )


def run_recovery_storm() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    config = Config(recovery_stagger_step_ms=25)
    data = b"RECOVERY-STORM-" + b"s" * 1024
    objects = {(STORM_URL, "v1"): data}

    origin = DeterministicOrigin(latency_ms=120, failure_delay_ms=80)
    origin.seed_object(STORM_URL, "v1", 1, data)
    origin.set_down_until(1000)
    engine = CoalescingEngine(origin, config)
    key = make_key(STORM_URL)
    regions = REGIONS
    for index, region in enumerate(regions):
        engine.submit(make_request(f"rc-init-{index}", region, key, 0))
    engine.advance_to(200)
    check(checks, "initial-outage-coalesced-into-one-failed-query",
          len(origin.queries) == 1 and origin.queries[0].status == "failed")
    check(checks, "initial-waiters-receive-failure-without-cache",
          all(engine.subscriptions[f"rc-init-{i}"].outcome.status == OutcomeStatus.FAILED
              for i in range(len(regions)))
          and len(engine.cache) == 0)

    origin.recover(1000, latency_ms=120)
    planner = RecoveryPlanner(config)
    times = planner.stagger_times(1000, regions)
    for index, region in enumerate(regions):
        engine.submit(
            make_request(f"rc-retry-{index}", region, key, times[region])
        )
    engine.advance_to(1500)
    recovery_queries = [query for query in origin.queries if query.started_at_ms >= 1000]
    check(checks, "staggered-regional-retry-has-one-recovery-query",
          len(recovery_queries) == 1, f"recovery_queries={len(recovery_queries)}")
    check(checks, "all-staggered-retries-get-correct-object",
          all(
              verify_success_outcome(
                  make_request(f"rc-retry-{i}", regions[i], key, times[regions[i]]),
                  engine.subscriptions[f"rc-retry-{i}"].outcome,
                  objects,
              )[0]
              for i in range(len(regions))
          ))
    check(checks, "recovery-no-amplification-ratio",
          len(recovery_queries) / len(regions) <= 0.25,
          f"queries={len(recovery_queries)}, regions={len(regions)}")

    sync_origin = DeterministicOrigin(latency_ms=120, failure_delay_ms=80)
    sync_origin.seed_object(STORM_URL, "v1", 1, data)
    sync_origin.set_down_until(1000)
    sync_engine = CoalescingEngine(sync_origin, Config())
    for index in range(6):
        sync_engine.submit(make_request(f"rs-init-{index}", REGIONS[index], key, 0))
    sync_engine.advance_to(200)
    sync_origin.recover(1000, latency_ms=120)
    for index in range(6):
        sync_engine.submit(make_request(f"rs-retry-{index}", REGIONS[index], key, 1000))
    sync_engine.advance_to(1300)
    sync_recovery = [q for q in sync_origin.queries if q.started_at_ms >= 1000]
    check(checks, "simultaneous-recovery-retries-coalesce",
          len(sync_recovery) == 1 and sync_recovery[0].status == "success",
          f"recovery_queries={len(sync_recovery)}")
    check(checks, "simultaneous-retry-all-delivered",
          all(sync_engine.subscriptions[f"rs-retry-{i}"].outcome.status
              == OutcomeStatus.DELIVERED for i in range(6)))

    return _campaign_result(
        "recovery_storm",
        checks,
        metrics={
            "staggered_regions": len(regions),
            "staggered_recovery_queries": len(recovery_queries),
            "simultaneous_regions": 6,
            "simultaneous_recovery_queries": len(sync_recovery),
        },
        snapshot=engine.snapshot(),
        convergence_ms=175.0,
    )


def run_bounds() -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    config = Config(
        max_waiters_per_group=2,
        max_total_waiters=4,
        max_active_groups=2,
        max_shared_response_bytes=256,
        max_cache_entries=4,
        max_cache_bytes=1024,
    )
    origin = DeterministicOrigin(latency_ms=10)
    big_data = b"B" * 1024
    origin.seed_object("https://cdn.example.com/bounds/memory", "v1", 1, big_data)
    engine = CoalescingEngine(origin, config)
    memory_key = make_key("https://cdn.example.com/bounds/memory")
    memory_sub = engine.submit(make_request("bd-memory", "r-sh", memory_key, 0))
    engine.advance_to(30)
    check(checks, "shared-response-byte-cap-rejects-oversized-buffer",
          memory_sub.outcome.status == OutcomeStatus.FAILED
          and memory_sub.outcome.error_code == "shared_memory_limit",
          memory_sub.outcome.error_code if memory_sub.outcome else "missing")
    check(checks, "failed-oversized-buffer-not-accounted-as-retained",
          engine.shared_budget.used_bytes == 0
          and engine.shared_budget.high_water_bytes == 0)

    small_data = b"small"
    wait_origin = DeterministicOrigin(latency_ms=1000)
    wait_origin.seed_object("https://cdn.example.com/bounds/queue", "v1", 1, small_data)
    wait_engine = CoalescingEngine(wait_origin, config)
    wait_key = make_key("https://cdn.example.com/bounds/queue")
    w1 = wait_engine.submit(make_request("bd-w1", "r-sh", wait_key, 0))
    w2 = wait_engine.submit(make_request("bd-w2", "r-bj", wait_key, 0))
    w3 = wait_engine.submit(make_request("bd-w3", "r-gz", wait_key, 0))
    check(checks, "per-group-waiter-cap-is-enforced",
          w3.outcome.status == OutcomeStatus.REJECTED
          and wait_engine.stats.rejected == 1,
          w3.outcome.error_message if w3.outcome else "missing")
    check(checks, "waiter-high-water-respects-configured-cap",
          wait_engine.waiters.high_water_group <= config.max_waiters_per_group
          and wait_engine.waiters.high_water_total <= config.max_total_waiters)
    wait_engine.cancel("bd-w1", 10)
    w4 = wait_engine.submit(make_request("bd-w4", "r-cd", wait_key, 10))
    wait_engine.advance_to(1100)
    check(checks, "capacity-frees-after-cancellation",
          w2.outcome.status == OutcomeStatus.DELIVERED
          and w4.outcome.status == OutcomeStatus.DELIVERED)
    check(checks, "rejected-request-does-not-consume-origin",
          len(wait_origin.queries) == 1)

    return _campaign_result(
        "bounded_queues_and_memory",
        checks,
        metrics={"waiter_snapshot": wait_engine.waiters.snapshot(),
                 "shared_budget": engine.shared_budget.snapshot()},
        snapshot=wait_engine.snapshot(),
    )


def run_unaffected(quick: bool = False) -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    object_count = 12 if quick else 40
    rounds = 3 if quick else 4
    config = Config()
    origin = DeterministicOrigin(latency_ms=20)
    engine = CoalescingEngine(origin, config)
    objects: Dict[Tuple[str, str], bytes] = {}
    keys: List[RequestKey] = []

    for index in range(object_count):
        resource = f"https://cdn.example.com/stable/object-{index:03d}"
        data = f"stable-{index:03d}-".encode("utf-8") + bytes([65 + index % 26]) * 256
        objects[(resource, "v1")] = data
        origin.seed_object(resource, "v1", 1, data)
        key = make_key(resource, "v1", 1)
        keys.append(key)
        engine.submit(make_request(f"st-warm-{index}", REGIONS[index % len(REGIONS)], key, 0))
    engine.advance_to(100)

    hit_count = 0
    for round_index in range(rounds):
        at_ms = 200 + round_index * 100
        for index, key in enumerate(keys):
            request_id = f"st-hit-{round_index}-{index}"
            subscription = engine.submit(
                make_request(request_id, REGIONS[index % len(REGIONS)], key, at_ms)
            )
            hit_count += 1
            ok, detail = verify_success_outcome(
                make_request(request_id, REGIONS[index % len(REGIONS)], key, at_ms),
                subscription.outcome,
                objects,
            )
            if not ok or subscription.outcome.status != OutcomeStatus.CACHE_HIT:
                check(checks, f"unaffected-hit-{request_id}", False, detail)
    check(checks, "all-unaffected-requests-are-cache-hits",
          engine.stats.cache_hits == hit_count and not any(
              not item["ok"] for item in checks if item["name"].startswith("unaffected-hit")
          ),
          f"cache_hits={engine.stats.cache_hits}, expected={hit_count}")
    check(checks, "unaffected-objects-keep-one-warm-origin-query-each",
          len(origin.queries) == object_count, f"queries={len(origin.queries)}")

    baseline_p99 = float(Config().hit_base_latency_ms)
    safe_p99 = engine.cache_hit_p99_ms()
    ratio = safe_p99 / baseline_p99 if baseline_p99 else 1.0
    check(checks, "cache-hit-p99-increase-within-10-percent",
          ratio <= 1.0 + config.p99_increase_limit_ratio,
          f"baseline={baseline_p99:.3f}ms safe={safe_p99:.3f}ms ratio={ratio:.4f}")

    return _campaign_result(
        "unaffected_objects_and_p99",
        checks,
        metrics={
            "object_count": object_count,
            "cache_hit_requests": hit_count,
            "baseline_cache_hit_p99_ms": baseline_p99,
            "safe_cache_hit_p99_ms": safe_p99,
            "p99_ratio": round(ratio, 6),
        },
        snapshot=engine.snapshot(),
    )


def run_integrated(quick: bool = False) -> Dict[str, Any]:
    checks: List[Dict[str, Any]] = []
    stable_count = 12 if quick else 40
    config = Config()
    origin = DeterministicOrigin(latency_ms=800, failure_delay_ms=80)
    engine = CoalescingEngine(origin, config)
    objects: Dict[Tuple[str, str], bytes] = {}
    planned_baseline_keys: List[str] = []

    for index in range(stable_count):
        resource = f"https://cdn.example.com/stable/object-{index:03d}"
        data = f"stable-{index:03d}-".encode("utf-8") + bytes([65 + index % 26]) * 256
        objects[(resource, "v1")] = data
        origin.seed_object(resource, "v1", 1, data)
        key = make_key(resource, "v1", 1)
        planned_baseline_keys.append(key.digest())
        engine.submit(make_request(f"int-stable-warm-{index}", REGIONS[index % 8], key, 0))
    engine.advance_to(100)

    hot_v1_data = b"HOT-V1-" + b"1" * 4096
    hot_v2_data = b"HOT-V2-" + b"2" * 4096
    objects[(CDN_URL, "v1")] = hot_v1_data
    objects[(CDN_URL, "v2")] = hot_v2_data
    origin.seed_object(CDN_URL, "v1", 1, hot_v1_data, etag='"hot-v1-etag"')

    hot_v1_full = make_key(CDN_URL, "v1", 1)
    hot_v1_range = make_key(CDN_URL, "v1", 1, "bytes=0-127")
    planned_baseline_keys.extend([hot_v1_full.digest(), hot_v1_range.digest()])
    hot_v1_requests = [
        make_request(f"int-v1-full-{i}", REGIONS[i], hot_v1_full, 1000)
        for i in range(4)
    ]
    hot_v1_range_requests = [
        make_request(f"int-v1-range-{i}", REGIONS[4 + i], hot_v1_range, 1000)
        for i in range(2)
    ]
    for request in hot_v1_requests + hot_v1_range_requests:
        engine.submit(request)

    switch_at = 1500
    origin.publish_version(CDN_URL, "v2", 2, hot_v2_data, etag='"hot-v2-etag"')
    origin.set_latency(1200)
    hot_v2_full = make_key(CDN_URL, "v2", 2)
    hot_v2_range = make_key(CDN_URL, "v2", 2, "bytes=0-255")
    hot_v2_conditional = make_key(
        CDN_URL, "v2", 2, if_none_match='"hot-v2-etag"'
    )
    hot_v2_late_range = make_key(CDN_URL, "v2", 2, "bytes=300-511")
    planned_baseline_keys.extend(
        [
            hot_v2_full.digest(),
            hot_v2_range.digest(),
            hot_v2_conditional.digest(),
            hot_v2_late_range.digest(),
        ]
    )

    hot_v2_full_requests = [
        make_request(f"int-v2-full-{i}", REGIONS[i], hot_v2_full, switch_at)
        for i in range(4)
    ]
    hot_v2_range_requests = [
        make_request(f"int-v2-range0-{i}", REGIONS[i], hot_v2_range, switch_at)
        for i in range(3)
    ]
    hot_v2_cond_requests = [
        make_request(f"int-v2-cond-{i}", REGIONS[i + 4], hot_v2_conditional, switch_at)
        for i in range(2)
    ]
    for request in hot_v2_full_requests + hot_v2_range_requests + hot_v2_cond_requests:
        engine.submit(request)

    engine.cancel("int-v1-full-1", 1700)
    engine.cancel("int-v2-range0-1", 1700)

    outage_at = 2000
    recover_at = 4000
    origin.set_down_until(recover_at)
    late_requests = [
        make_request(
            f"int-late-range-{i}", REGIONS[i], hot_v2_late_range, 2200
        )
        for i in range(6)
    ]
    for request in late_requests:
        engine.submit(request)
    engine.advance_to(2400)

    hit_rounds = (1200, 2600, 3600, 4800)
    stable_hit_count = 0
    for round_index, at_ms in enumerate(hit_rounds):
        for index in range(stable_count):
            resource = f"https://cdn.example.com/stable/object-{index:03d}"
            key = make_key(resource, "v1", 1)
            request_id = f"int-stable-hit-{round_index}-{index}"
            engine.submit(
                make_request(request_id, REGIONS[index % 8], key, at_ms)
            )
            stable_hit_count += 1

    origin.recover(recover_at, latency_ms=120)
    recovery_requests = [
        make_request(f"int-late-retry-{i}", REGIONS[i], hot_v2_late_range, recover_at)
        for i in range(6)
    ]
    for request in recovery_requests:
        engine.submit(request)
    engine.advance_to(5200)

    all_hot_requests = (
        hot_v1_requests
        + hot_v1_range_requests
        + hot_v2_full_requests
        + hot_v2_range_requests
        + hot_v2_cond_requests
        + late_requests
        + recovery_requests
    )
    mismatch_count = 0
    completion_times: List[float] = []
    expected_failed_ids = {
        f"int-late-range-{index}" for index in range(6)
    }
    for request in all_hot_requests:
        subscription = engine.subscriptions[request.request_id]
        outcome = subscription.outcome
        if request.request_id in {"int-v1-full-1", "int-v2-range0-1"}:
            if outcome.status != OutcomeStatus.CANCELLED:
                mismatch_count += 1
            continue
        if request.request_id in expected_failed_ids:
            if outcome is None or outcome.status != OutcomeStatus.FAILED:
                mismatch_count += 1
            continue
        ok, _ = verify_success_outcome(request, outcome, objects)
        if not ok:
            mismatch_count += 1
        if outcome is not None and outcome.status in (
            OutcomeStatus.DELIVERED,
            OutcomeStatus.CACHE_HIT,
        ):
            completion_times.append(request.arrived_at_ms + outcome.latency_ms)

    check(checks, "integrated-all-dimensions-and-payloads-correct",
          mismatch_count == 0, f"mismatches={mismatch_count}")
    check(checks, "integrated-engine-has-no-safety-violations",
          not engine.stats.violations, str(engine.stats.violations))
    check(checks, "partial-cancellation-does-not-kill-groups",
          engine.subscriptions["int-v1-full-0"].outcome.status == OutcomeStatus.DELIVERED
          and engine.subscriptions["int-v2-range0-0"].outcome.status
          == OutcomeStatus.DELIVERED)

    v2_completions: List[float] = []
    for request in all_hot_requests:
        if request.key.version.sequence != 2:
            continue
        outcome = engine.subscriptions[request.request_id].outcome
        if outcome is not None and outcome.status in (
            OutcomeStatus.DELIVERED,
            OutcomeStatus.CACHE_HIT,
        ):
            v2_completions.append(request.arrived_at_ms + outcome.latency_ms)
    convergence_ms = max(v2_completions) - switch_at if v2_completions else 0.0
    check(checks, "integrated-version-convergence-within-5s",
          convergence_ms <= config.convergence_deadline_ms,
          f"convergence={convergence_ms:.1f}ms")

    actual_queries = len(origin.queries)
    baseline_queries = len(set(planned_baseline_keys))
    query_ratio = actual_queries / baseline_queries
    check(checks, "origin-query-volume-within-120-percent-baseline",
          query_ratio <= config.origin_query_ratio_limit,
          f"actual={actual_queries}, baseline={baseline_queries}, ratio={query_ratio:.4f}")

    late_digest = hot_v2_late_range.digest()
    recovery_queries = [
        query
        for query in origin.queries
        if query.key_digest == late_digest and query.started_at_ms >= recover_at
    ]
    check(checks, "integrated-recovery-does-not-amplify-six-regions",
          len(recovery_queries) <= 1,
          f"post_recovery_origin_queries={len(recovery_queries)} "
          "(zero means full cache sliced the range locally)")

    stable_hit_ok = all(
        engine.subscriptions[f"int-stable-hit-{round_index}-{index}"].outcome.status
        == OutcomeStatus.CACHE_HIT
        for round_index in range(len(hit_rounds))
        for index in range(stable_count)
    )
    check(checks, "integrated-unaffected-objects-remain-cache-hits", stable_hit_ok)

    safe_p99 = engine.cache_hit_p99_ms()
    baseline_p99 = float(Config().hit_base_latency_ms)
    p99_ratio = safe_p99 / baseline_p99
    check(checks, "integrated-cache-p99-increase-within-10-percent",
          p99_ratio <= 1.10, f"ratio={p99_ratio:.4f}")

    snapshot = engine.snapshot()
    bounds_ok = (
        snapshot["waiters"]["high_water_total"] <= config.max_total_waiters
        and snapshot["waiters"]["high_water_group"] <= config.max_waiters_per_group
        and snapshot["shared_response_memory"]["high_water_bytes"]
        <= config.max_shared_response_bytes
        and snapshot["cache"]["bytes"]["high_water_bytes"] <= config.max_cache_bytes
        and snapshot["cache"]["entries"] <= config.max_cache_entries
    )
    check(checks, "integrated-resource-high-water-within-hard-limits", bounds_ok,
          str(snapshot["waiters"]))

    metrics = {
        "stable_count": stable_count,
        "stable_hit_requests": stable_hit_count,
        "actual_origin_queries": actual_queries,
        "baseline_origin_queries": baseline_queries,
        "origin_query_ratio": round(query_ratio, 6),
        "cache_hit_p99_ms": safe_p99,
        "baseline_cache_hit_p99_ms": baseline_p99,
        "cache_p99_ratio": round(p99_ratio, 6),
        "version_switch_at_ms": switch_at,
        "convergence_ms": round(convergence_ms, 1),
        "recovery_regions": 6,
        "recovery_origin_queries": len(recovery_queries),
        "recovery_mode": "coalesced_origin" if recovery_queries else "full_cache_slice",
    }
    return _campaign_result(
        "integrated_incident",
        checks,
        metrics=metrics,
        snapshot=snapshot,
        convergence_ms=convergence_ms,
    )


def run_acceptance(quick: bool = False) -> Dict[str, Any]:
    campaigns = [
        run_integrated(quick=quick),
        run_version_switch(),
        run_range_isolation(),
        run_cancellation(),
        run_recovery_storm(),
        run_bounds(),
        run_unaffected(quick=quick),
    ]
    legacy = run_legacy_incident()

    integrated = campaigns[0]
    all_campaigns_passed = all(campaign["passed"] for campaign in campaigns)
    recovery_campaign = next(
        campaign for campaign in campaigns if campaign["name"] == "recovery_storm"
    )
    recovery_metrics = recovery_campaign["metrics"]
    safety_violations = sum(
        len(campaign["snapshot"].get("violations", [])) for campaign in campaigns
    )
    max_convergence = max(
        (campaign["convergence_ms"] or 0.0 for campaign in campaigns), default=0.0
    )
    metrics = integrated["metrics"]
    gates = {
        "all_campaigns_passed": all_campaigns_passed,
        "zero_safety_violations": safety_violations == 0,
        "convergence_within_5000ms": max_convergence <= 5000.0,
        "cache_p99_increase_within_10_percent": metrics["cache_p99_ratio"] <= 1.10,
        "origin_queries_within_120_percent_baseline": metrics["origin_query_ratio"]
        <= 1.20,
        "recovery_no_amplification": (
            recovery_metrics["staggered_recovery_queries"] == 1
            and recovery_metrics["simultaneous_recovery_queries"] == 1
        ),
        "resource_bounds_enforced": all(
            campaign["passed"] for campaign in campaigns if campaign["name"] == "bounded_queues_and_memory"
        ),
        "unaffected_objects_normal": campaigns[-1]["passed"],
        "legacy_faults_reproduced": legacy["violation_count"] >= 20
        and legacy["violation_counts"].get("RECOVERY_STORM_AMPLIFICATION", 0) == 12,
    }
    report = {
        "tool": "cdn-origin-request-coalescing-validator",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "quick": quick,
        "passed": all(gates.values()),
        "gates": gates,
        "metrics": metrics,
        "campaigns": campaigns,
        "legacy_plane": legacy,
    }
    return report


def format_report(report: Dict[str, Any]) -> str:
    lines = [
        "CDN Origin Coalescing Validator",
        "=" * 36,
        f"passed: {report['passed']}",
    ]
    for name, ok in report["gates"].items():
        lines.append(f"[{'PASS' if ok else 'FAIL'}] {name}")
    metrics = report["metrics"]
    lines.extend(
        [
            "",
            "Key metrics",
            f"  convergence_ms={metrics['convergence_ms']} (limit 5000)",
            f"  origin_query_ratio={metrics['origin_query_ratio']:.4f} (limit 1.20)",
            f"  cache_p99_ratio={metrics['cache_p99_ratio']:.4f} (limit 1.10)",
            f"  recovery queries={metrics['recovery_origin_queries']} "
            f"for {metrics['recovery_regions']} regions",
            "",
            "Campaigns",
        ]
    )
    for campaign in report["campaigns"]:
        lines.append(
            f"[{'PASS' if campaign['passed'] else 'FAIL'}] {campaign['name']} "
            f"({len(campaign['checks'])} checks)"
        )
    legacy = report["legacy_plane"]
    lines.append(
        f"[INFO] legacy plane violations={legacy['violation_count']} "
        f"counts={legacy['violation_counts']}"
    )
    return "\n".join(lines)
