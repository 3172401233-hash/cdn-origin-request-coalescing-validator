"""Version-monotonic, byte-bounded cache with exact and full-object slicing."""

from __future__ import annotations

from collections import OrderedDict
from typing import Dict, Optional, Tuple

from .bounded import ByteBudget, CapacityExceeded
from .model import (
    Config,
    OriginResponse,
    RequestKey,
    ValidationCondition,
)

ENTRY_OVERHEAD_BYTES = 128


class CacheEntry:
    __slots__ = (
        "key",
        "response",
        "stored_at_ms",
        "expires_at_ms",
        "size_bytes",
        "last_used_at_ms",
    )

    def __init__(
        self,
        key: RequestKey,
        response: OriginResponse,
        stored_at_ms: int,
        ttl_ms: int,
    ):
        self.key = key
        self.response = response
        self.stored_at_ms = stored_at_ms
        self.expires_at_ms = stored_at_ms + ttl_ms
        self.size_bytes = response.byte_count + ENTRY_OVERHEAD_BYTES
        self.last_used_at_ms = stored_at_ms

    def fresh(self, now_ms: int) -> bool:
        return now_ms < self.expires_at_ms


class VersionedCache:
    def __init__(self, config: Optional[Config] = None):
        self.config = config or Config()
        self._entries: "OrderedDict[str, CacheEntry]" = OrderedDict()
        self._full_index: Dict[Tuple[str, str], str] = {}
        self.budget = ByteBudget(self.config.max_cache_bytes, "cache_bytes")
        self.evictions = 0
        self.expirations = 0
        self.purges = 0

    def __len__(self) -> int:
        return len(self._entries)

    def _condition_matches(
        self, condition: ValidationCondition, response: OriginResponse
    ) -> bool:
        if condition.if_none_match:
            requested = condition.if_none_match.strip()
            actual = response.etag.strip()
            if requested == "*" or requested == actual:
                return True
            requested_etags = {item.strip() for item in requested.split(",")}
            if actual in requested_etags or actual.strip('"') in {
                item.strip('"') for item in requested_etags
            }:
                return True
            return False
        return True

    def _touch(self, digest: str, now_ms: int) -> CacheEntry:
        self._entries.move_to_end(digest)
        entry = self._entries[digest]
        entry.last_used_at_ms = now_ms
        return entry

    def lookup(self, key: RequestKey, now_ms: int) -> Optional[OriginResponse]:
        digest = key.digest()
        entry = self._entries.get(digest)
        if entry is not None:
            if not entry.fresh(now_ms):
                self._remove(digest)
                self.expirations += 1
            elif entry.response.version.sequence >= key.version.sequence:
                return self._touch(digest, now_ms).response

        if key.range_spec.canonical != "full":
            return self._lookup_full_for_range(key, now_ms)
        return None

    def _lookup_full_for_range(
        self, key: RequestKey, now_ms: int
    ) -> Optional[OriginResponse]:
        index_key = (key.resource_key, key.version.canonical)
        digest = self._full_index.get(index_key)
        if digest is None:
            return None
        entry = self._entries.get(digest)
        if entry is None:
            self._full_index.pop(index_key, None)
            return None
        if not entry.fresh(now_ms):
            self._remove(digest)
            self.expirations += 1
            return None
        if entry.response.version.sequence < key.version.sequence:
            return None
        if not entry.response.is_full:
            return None
        if not self._condition_matches(key.condition, entry.response):
            return None
        self._touch(digest, now_ms)
        slice_ = key.range_spec.select(entry.response.data)
        return OriginResponse(
            status=206,
            resource=key.resource_key,
            version=entry.response.version,
            etag=entry.response.etag,
            data=slice_.data,
            requested_range=key.range_spec,
            actual_range=slice_,
            last_modified=entry.response.last_modified,
        )

    def put(
        self,
        key: RequestKey,
        response: OriginResponse,
        now_ms: int,
        *,
        ttl_ms: Optional[int] = None,
    ) -> CacheEntry:
        ttl = self.config.cache_ttl_ms if ttl_ms is None else ttl_ms
        digest = key.digest()
        if digest in self._entries:
            old = self._entries[digest]
            self.budget.release(old.size_bytes)
            self._entries.pop(digest)

        entry = CacheEntry(key, response, now_ms, ttl)
        if entry.size_bytes > self.config.max_cache_bytes:
            raise CapacityExceeded(
                "cache_entry", entry.size_bytes, self.config.max_cache_bytes
            )

        while len(self._entries) >= self.config.max_cache_entries or (
            self.budget.used_bytes + entry.size_bytes > self.config.max_cache_bytes
            and self._entries
        ):
            oldest_digest, oldest = self._entries.popitem(last=False)
            self.budget.release(oldest.size_bytes)
            if oldest.key.range_spec.canonical == "full":
                self._full_index.pop(
                    (oldest.key.resource_key, oldest.key.version.canonical), None
                )
            self.evictions += 1

        self.budget.charge(entry.size_bytes)
        self._entries[digest] = entry
        if response.is_full and response.status == 200:
            self._full_index[(key.resource_key, key.version.canonical)] = digest
        return entry

    def advance_version(self, resource: str, sequence: int) -> int:
        removed = 0
        for digest, entry in list(self._entries.items()):
            if entry.key.resource_key == resource and entry.response.version.sequence < sequence:
                self._remove(digest)
                removed += 1
        self.purges += removed
        return removed

    def _remove(self, digest: str) -> None:
        entry = self._entries.pop(digest, None)
        if entry is None:
            return
        self.budget.release(entry.size_bytes)
        if entry.key.range_spec.canonical == "full":
            self._full_index.pop(
                (entry.key.resource_key, entry.key.version.canonical), None
            )

    def snapshot(self) -> Dict[str, object]:
        return {
            "entries": len(self._entries),
            "max_entries": self.config.max_cache_entries,
            "evictions": self.evictions,
            "expirations": self.expirations,
            "purges": self.purges,
            "bytes": self.budget.snapshot(),
        }
