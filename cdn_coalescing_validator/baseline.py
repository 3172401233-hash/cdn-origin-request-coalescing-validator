"""Intentional legacy/buggy plane used only as a reproducible contrast."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List

from .model import canonical_resource


@dataclass
class LegacyDelivery:
    request_id: str
    region: str
    requested_version: str
    requested_range: str
    delivered_version: str
    delivered_range: str
    correct: bool
    violation_codes: List[str] = field(default_factory=list)


class LegacyUrlOnlyCdn:
    """Naive coalescer keyed only by URL, reproducing the reported defects."""

    def __init__(self) -> None:
        self.active_groups: Dict[str, dict] = {}
        self.origin_queries = 0
        self.deliveries: List[LegacyDelivery] = []
        self.violations: List[dict] = []

    def _record_violation(self, code: str, request_id: str, detail: str) -> None:
        self.violations.append(
            {"code": code, "request_id": request_id, "detail": detail}
        )

    def submit(
        self,
        request_id: str,
        region: str,
        url: str,
        requested_version: str,
        requested_range: str,
        *,
        response_version: str,
        response_range: str,
    ) -> LegacyDelivery:
        url_key = canonical_resource(url)
        group = self.active_groups.get(url_key)
        if group is None:
            self.origin_queries += 1
            group = {
                "response_version": response_version,
                "response_range": response_range,
                "waiters": [],
            }
            self.active_groups[url_key] = group
        group["waiters"].append(request_id)

        codes: List[str] = []
        if requested_version != group["response_version"]:
            codes.append("VERSION_CROSS_SHARE")
            self._record_violation(
                "VERSION_CROSS_SHARE",
                request_id,
                f"{requested_version} waiter received {group['response_version']}",
            )
        if requested_range != group["response_range"]:
            codes.append("FULL_RANGE_POLLUTION")
            self._record_violation(
                "FULL_RANGE_POLLUTION",
                request_id,
                f"{requested_range} waiter received {group['response_range']}",
            )

        delivery = LegacyDelivery(
            request_id=request_id,
            region=region,
            requested_version=requested_version,
            requested_range=requested_range,
            delivered_version=group["response_version"],
            delivered_range=group["response_range"],
            correct=not codes,
            violation_codes=codes,
        )
        self.deliveries.append(delivery)
        return delivery

    def complete_group(self, url: str) -> None:
        self.active_groups.pop(canonical_resource(url), None)


def run_legacy_incident() -> dict:
    """Replay the same three failure families on the unsafe implementation."""
    cdn = LegacyUrlOnlyCdn()
    url = "https://cdn.example.com/media/clip.mp4"

    cdn.submit(
        "legacy-v1-leader", "r-sh", url, "v1", "full",
        response_version="v1", response_range="full",
    )
    for index, region in enumerate(("r-bj", "r-gz", "r-cd", "r-hk")):
        cdn.submit(
            f"legacy-v2-{index}", region, url, "v2", "full",
            response_version="v1", response_range="full",
        )
    cdn.complete_group(url)

    cdn.submit(
        "legacy-range-leader", "r-sh", url, "v2", "bytes=0-99",
        response_version="v2", response_range="bytes=0-99",
    )
    for index, region in enumerate(("r-bj", "r-gz")):
        cdn.submit(
            f"legacy-full-after-range-{index}", region, url, "v2", "full",
            response_version="v2", response_range="bytes=0-99",
        )
    for index in range(3):
        cdn.submit(
            f"legacy-other-range-{index}", f"r-{index}", url, "v2",
            "bytes=200-299",
            response_version="v2", response_range="bytes=0-99",
        )
    cdn.complete_group(url)

    regions = ("r-sh", "r-bj", "r-gz", "r-cd", "r-hk", "r-tw", "r-sg", "r-jp",
               "r-kr", "r-de", "r-us", "r-br")
    for index, region in enumerate(regions):
        cdn.origin_queries += 1
        cdn._record_violation(
            "RECOVERY_STORM_AMPLIFICATION",
            f"legacy-retry-{index}",
            f"{region} independently queried origin after recovery",
        )

    code_counts: Dict[str, int] = {}
    for violation in cdn.violations:
        code_counts[violation["code"]] = code_counts.get(violation["code"], 0) + 1

    return {
        "plane": "legacy-url-only-and-regional-retry",
        "expected_to_fail": True,
        "origin_queries": cdn.origin_queries,
        "delivery_count": len(cdn.deliveries),
        "violation_count": len(cdn.violations),
        "violation_counts": code_counts,
        "violations": cdn.violations,
        "summary": (
            "URL-only coalescing mixes versions and ranges; disconnected regional "
            "retries create a second origin wave."
        ),
    }
