"""Hard, testable bounds for waiter sets and shared/cached bytes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict


class CapacityExceeded(RuntimeError):
    def __init__(self, category: str, used: int, limit: int):
        super().__init__(f"{category} capacity exceeded: {used} > {limit}")
        self.category = category
        self.used = used
        self.limit = limit


class ByteBudget:
    def __init__(self, limit_bytes: int, name: str = "memory"):
        if limit_bytes <= 0:
            raise ValueError("limit_bytes must be positive")
        self.limit_bytes = limit_bytes
        self.name = name
        self.used_bytes = 0
        self.high_water_bytes = 0

    def charge(self, byte_count: int) -> None:
        if byte_count < 0:
            raise ValueError("byte_count must be non-negative")
        if self.used_bytes + byte_count > self.limit_bytes:
            raise CapacityExceeded(self.name, self.used_bytes + byte_count, self.limit_bytes)
        self.used_bytes += byte_count
        self.high_water_bytes = max(self.high_water_bytes, self.used_bytes)

    def release(self, byte_count: int) -> None:
        self.used_bytes = max(0, self.used_bytes - byte_count)

    def snapshot(self) -> Dict[str, int]:
        return {
            "used_bytes": self.used_bytes,
            "high_water_bytes": self.high_water_bytes,
            "limit_bytes": self.limit_bytes,
        }


@dataclass
class WaiterRegistry:
    max_per_group: int
    max_total: int
    group_counts: Dict[str, int]
    total: int = 0
    high_water_total: int = 0
    high_water_group: int = 0

    @classmethod
    def create(cls, max_per_group: int, max_total: int) -> "WaiterRegistry":
        return cls(max_per_group=max_per_group, max_total=max_total, group_counts={})

    def add(self, group_id: str) -> None:
        group_count = self.group_counts.get(group_id, 0)
        if group_count >= self.max_per_group:
            raise CapacityExceeded("waiters_per_group", group_count + 1, self.max_per_group)
        if self.total >= self.max_total:
            raise CapacityExceeded("total_waiters", self.total + 1, self.max_total)
        self.group_counts[group_id] = group_count + 1
        self.total += 1
        self.high_water_total = max(self.high_water_total, self.total)
        self.high_water_group = max(self.high_water_group, group_count + 1)

    def remove(self, group_id: str) -> None:
        count = self.group_counts.get(group_id, 0)
        if count <= 1:
            self.group_counts.pop(group_id, None)
        else:
            self.group_counts[group_id] = count - 1
        self.total = max(0, self.total - 1)

    def group_size(self, group_id: str) -> int:
        return self.group_counts.get(group_id, 0)

    def snapshot(self) -> Dict[str, int]:
        return {
            "total": self.total,
            "high_water_total": self.high_water_total,
            "limit_total": self.max_total,
            "high_water_group": self.high_water_group,
            "limit_per_group": self.max_per_group,
        }
