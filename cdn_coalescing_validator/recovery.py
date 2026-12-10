"""Deterministic recovery scheduling that prevents synchronized retry waves."""

from __future__ import annotations

from typing import Dict, Iterable

from .model import Config


class RecoveryPlanner:
    """Assigns deterministic, bounded stagger times to regional retries."""

    def __init__(self, config: Config):
        self.config = config

    def stagger_times(
        self,
        recovery_at_ms: int,
        regions: Iterable[str],
        *,
        step_ms: int | None = None,
    ) -> Dict[str, int]:
        step = self.config.recovery_stagger_step_ms if step_ms is None else step_ms
        if step < 0:
            raise ValueError("stagger step must be non-negative")
        ordered_regions = sorted(set(regions))
        return {
            region: recovery_at_ms + index * step
            for index, region in enumerate(ordered_regions)
        }

    def simultaneous_times(
        self, recovery_at_ms: int, regions: Iterable[str]
    ) -> Dict[str, int]:
        return {region: recovery_at_ms for region in sorted(set(regions))}
