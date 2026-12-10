import tempfile
import unittest
from pathlib import Path

from cdn_coalescing_validator.cli import main as cli_main
from cdn_coalescing_validator.model import (
    Config,
    OutcomeStatus,
    RangeSpec,
    canonical_resource,
)
from cdn_coalescing_validator.engine import CoalescingEngine
from cdn_coalescing_validator.origin import DeterministicOrigin
from cdn_coalescing_validator.recovery import RecoveryPlanner
from cdn_coalescing_validator.scenario import (
    CDN_URL,
    make_key,
    make_request,
    run_acceptance,
)


class KeyAndRangeTests(unittest.TestCase):
    def test_canonical_url_sorts_query_and_drops_fragment(self):
        left = canonical_resource("https://Example.com/a?b=2&a=1#old")
        right = canonical_resource("https://example.com/a?a=1&b=2#new")
        self.assertEqual(left, right)
        self.assertEqual(left, "https://example.com/a?a=1&b=2")

    def test_strict_identity_includes_version_range_and_condition(self):
        base = make_key(version_id="v1", sequence=1)
        different_version = make_key(version_id="v2", sequence=2)
        different_range = make_key(range_header="bytes=0-99")
        different_condition = make_key(if_none_match='"other"')
        keys = {base.digest(), different_version.digest(),
                different_range.digest(), different_condition.digest()}
        self.assertEqual(len(keys), 4)
        self.assertNotEqual(base.identity(), different_version.identity())
        self.assertNotEqual(base.identity(), different_range.identity())
        self.assertNotEqual(base.identity(), different_condition.identity())

    def test_range_spec_selects_exact_bytes(self):
        data = bytes(range(256)) * 4
        closed = RangeSpec.parse("bytes=10-19").select(data)
        self.assertEqual(closed.data, data[10:20])
        self.assertEqual(closed.content_range, "bytes 10-19/1024")
        open_range = RangeSpec.parse("bytes=1000-").select(data)
        self.assertEqual(open_range.data, data[1000:])
        suffix = RangeSpec.parse("bytes=-32").select(data)
        self.assertEqual(suffix.data, data[-32:])
        self.assertEqual(suffix.start, len(data) - 32)


class EngineCoalescingTests(unittest.TestCase):
    def setUp(self):
        self.data = bytes(index % 256 for index in range(4096))
        self.origin = DeterministicOrigin(latency_ms=100)
        self.origin.seed_object(CDN_URL, "v1", 1, self.data, etag='"v1"')
        self.engine = CoalescingEngine(self.origin, Config())

    def submit(self, request_id, key=None, at_ms=0, region="r-sh"):
        key = key or make_key()
        return self.engine.submit(make_request(request_id, region, key, at_ms))

    def test_identical_strict_requests_share_one_origin_query(self):
        subscriptions = [
            self.submit("same-1", region="r-sh"),
            self.submit("same-2", region="r-bj"),
            self.submit("same-3", region="r-gz"),
        ]
        self.assertEqual(len(self.origin.queries), 1)
        self.assertEqual(self.engine.stats.coalesced_joins, 2)
        self.engine.advance_to(110)
        for subscription in subscriptions:
            self.assertEqual(subscription.outcome.status, OutcomeStatus.DELIVERED)
            self.assertEqual(subscription.outcome.response.data, self.data)
        self.assertEqual(self.origin.queries[0].status, "success")

    def test_versions_never_cross_share(self):
        v2_data = b"NEW-" + b"2" * 100
        self.origin.seed_object(CDN_URL, "v2", 2, v2_data, etag='"v2"')
        old_key = make_key(version_id="v1", sequence=1)
        new_key = make_key(version_id="v2", sequence=2)
        old_sub = self.submit("version-old", old_key)
        new_sub = self.submit("version-new", new_key)
        self.engine.advance_to(110)
        self.assertEqual(len(self.origin.queries), 2)
        self.assertEqual(old_sub.outcome.response.data, self.data)
        self.assertEqual(new_sub.outcome.response.data, v2_data)
        self.assertEqual(new_sub.outcome.response.version.version_id, "v2")

    def test_full_and_range_responses_are_isolated(self):
        full_key = make_key()
        range_key = make_key(range_header="bytes=0-99")
        full_sub = self.submit("range-full", full_key)
        range_sub = self.submit("range-part", range_key)
        self.engine.advance_to(110)
        self.assertEqual(len(self.origin.queries), 2)
        self.assertTrue(full_sub.outcome.response.is_full)
        self.assertEqual(full_sub.outcome.response.data, self.data)
        self.assertFalse(range_sub.outcome.response.is_full)
        self.assertEqual(range_sub.outcome.response.data, self.data[:100])
        self.assertEqual(
            range_sub.outcome.response.actual_range.content_range,
            "bytes 0-99/4096",
        )

    def test_validation_conditions_are_separate_keys(self):
        key_a = make_key(if_none_match='"a"')
        key_b = make_key(if_none_match='"b"')
        same_a = make_key(if_none_match='"a"')
        self.submit("cond-a-1", key_a)
        self.submit("cond-b", key_b)
        self.submit("cond-a-2", same_a)
        self.assertEqual(len(self.origin.queries), 2)
        self.assertEqual(self.engine.stats.coalesced_joins, 1)

    def test_partial_cancellation_isolates_subscriber(self):
        subscriptions = [self.submit(f"cancel-{index}") for index in range(4)]
        self.engine.cancel("cancel-1", 50)
        self.engine.cancel("cancel-3", 50)
        self.assertEqual(subscriptions[1].outcome.status, OutcomeStatus.CANCELLED)
        self.assertEqual(subscriptions[3].outcome.status, OutcomeStatus.CANCELLED)
        self.assertEqual(len(self.engine.groups), 1)
        self.assertFalse(self.engine.groups[make_key().digest()].origin_call.canceled)
        self.engine.advance_to(110)
        self.assertEqual(subscriptions[0].outcome.status, OutcomeStatus.DELIVERED)
        self.assertEqual(subscriptions[2].outcome.status, OutcomeStatus.DELIVERED)
        self.assertEqual(self.origin.queries[0].status, "success")

    def test_last_cancellation_aborts_and_does_not_cache(self):
        subscription = self.submit("last-cancel")
        self.engine.cancel("last-cancel", 20)
        self.assertEqual(subscription.outcome.status, OutcomeStatus.CANCELLED)
        self.assertEqual(len(self.engine.groups), 0)
        self.assertEqual(self.origin.queries[0].status, "canceled")
        self.engine.advance_to(110)
        self.assertEqual(len(self.engine.cache), 0)

        retry = self.submit("after-cancel", at_ms=200)
        self.engine.advance_to(310)
        self.assertEqual(retry.outcome.status, OutcomeStatus.DELIVERED)
        self.assertEqual(len(self.origin.queries), 2)
        self.assertEqual(self.origin.queries[0].status, "canceled")
        self.assertEqual(self.origin.queries[1].status, "success")

    def test_failure_is_not_cached_and_later_request_refetches(self):
        self.origin.set_down_until(1000)
        failed = self.submit("failure-request", at_ms=0)
        self.engine.advance_to(100)
        self.assertEqual(failed.outcome.status, OutcomeStatus.FAILED)
        self.assertEqual(failed.outcome.error_code, "origin_unavailable")
        self.assertEqual(len(self.engine.cache), 0)

        self.origin.recover(1000, latency_ms=10)
        retry = self.submit("recovery-request", at_ms=1000)
        self.engine.advance_to(1100)
        self.assertEqual(retry.outcome.status, OutcomeStatus.DELIVERED)
        self.assertEqual(len(self.origin.queries), 2)
        self.assertEqual(self.origin.queries[0].status, "failed")
        self.assertEqual(self.origin.queries[1].status, "success")

    def test_waiter_capacity_is_hard_enforced(self):
        config = Config(max_waiters_per_group=2, max_total_waiters=2)
        origin = DeterministicOrigin(latency_ms=1000)
        origin.seed_object(CDN_URL, "v1", 1, b"small")
        engine = CoalescingEngine(origin, config)
        key = make_key()
        first = engine.submit(make_request("cap-1", "r-sh", key, 0))
        second = engine.submit(make_request("cap-2", "r-bj", key, 0))
        third = engine.submit(make_request("cap-3", "r-gz", key, 0))
        self.assertEqual(first.outcome is None or first.active, True)
        self.assertEqual(second.outcome is None or second.active, True)
        self.assertEqual(third.outcome.status, OutcomeStatus.REJECTED)
        self.assertEqual(engine.stats.rejected, 1)
        self.assertLessEqual(engine.waiters.high_water_group, 2)

    def test_shared_response_memory_cap_is_hard_enforced(self):
        config = Config(max_shared_response_bytes=16)
        origin = DeterministicOrigin(latency_ms=1)
        origin.seed_object(CDN_URL, "v1", 1, b"x" * 1024)
        engine = CoalescingEngine(origin, config)
        subscription = engine.submit(make_request("memory-cap", "r-sh", make_key(), 0))
        engine.advance_to(20)
        self.assertEqual(subscription.outcome.status, OutcomeStatus.FAILED)
        self.assertEqual(subscription.outcome.error_code, "shared_memory_limit")
        self.assertEqual(engine.shared_budget.used_bytes, 0)
        self.assertEqual(engine.shared_budget.high_water_bytes, 0)

    def test_cache_byte_limit_evicts_lru_entries(self):
        config = Config(max_cache_entries=2, max_cache_bytes=1024)
        origin = DeterministicOrigin(latency_ms=1)
        engine = CoalescingEngine(origin, config)
        for index in range(3):
            resource = f"https://cdn.example.com/cache/{index}"
            origin.seed_object(resource, "v1", 1, bytes([index]) * 300)
            engine.submit(
                make_request(f"cache-put-{index}", "r-sh", make_key(resource), 0)
            )
        engine.advance_to(20)
        self.assertLessEqual(len(engine.cache), 2)
        self.assertLessEqual(engine.cache.budget.used_bytes, 1024)
        self.assertGreaterEqual(engine.cache.evictions, 1)

    def test_recovery_planner_staggers_regions_deterministically(self):
        planner = RecoveryPlanner(Config(recovery_stagger_step_ms=25))
        times = planner.stagger_times(1000, ("r-b", "r-a", "r-c"))
        self.assertEqual(
            times,
            {"r-a": 1000, "r-b": 1025, "r-c": 1050},
        )


class AcceptanceReportTests(unittest.TestCase):
    def test_quick_acceptance_report_passes_all_gates(self):
        report = run_acceptance(quick=True)
        failed = [
            (campaign["name"], check["name"], check["detail"])
            for campaign in report["campaigns"]
            for check in campaign["checks"]
            if not check["ok"]
        ]
        self.assertEqual(failed, [], msg=str(failed))
        self.assertTrue(report["passed"])
        for gate, ok in report["gates"].items():
            self.assertTrue(ok, msg=f"gate {gate} failed")
        metrics = report["metrics"]
        self.assertLessEqual(metrics["convergence_ms"], 5000)
        self.assertLessEqual(metrics["cache_p99_ratio"], 1.10)
        self.assertLessEqual(metrics["origin_query_ratio"], 1.20)
        self.assertGreaterEqual(
            report["legacy_plane"]["violation_counts"].get(
                "RECOVERY_STORM_AMPLIFICATION", 0
            ),
            12,
        )

    def test_cli_writes_json_and_result(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            exit_code = cli_main(
                ["--quick", "--output", str(output), "--fail-on-failure"]
            )
            self.assertEqual(exit_code, 0)
            self.assertTrue(output.exists())
            self.assertTrue((Path(directory) / "result.json").exists())


if __name__ == "__main__":
    unittest.main()
