"""Deterministic priority clock for replayable incident timelines."""

from __future__ import annotations

import heapq
from typing import Callable, List, Tuple


class VirtualClock:
    def __init__(self, now_ms: int = 0):
        self.now_ms = now_ms
        self._heap: List[Tuple[int, int, Callable[[], None]]] = []
        self._sequence = 0

    def schedule_at(self, at_ms: int, callback: Callable[[], None]) -> int:
        if at_ms < self.now_ms:
            raise ValueError("cannot schedule an event in the past")
        self._sequence += 1
        heapq.heappush(self._heap, (at_ms, self._sequence, callback))
        return self._sequence

    def schedule_after(self, delay_ms: int, callback: Callable[[], None]) -> int:
        if delay_ms < 0:
            raise ValueError("delay must be non-negative")
        return self.schedule_at(self.now_ms + delay_ms, callback)

    def advance_to(self, target_ms: int) -> int:
        processed = 0
        while self._heap and self._heap[0][0] <= target_ms:
            at_ms, _, callback = heapq.heappop(self._heap)
            self.now_ms = at_ms
            callback()
            processed += 1
        self.now_ms = target_ms
        return processed

    def pending_count(self) -> int:
        return len(self._heap)

    def next_at(self) -> int | None:
        return self._heap[0][0] if self._heap else None
