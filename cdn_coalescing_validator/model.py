"""Domain objects and explicit SLO/resource configuration."""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

KiB = 1024
MiB = 1024 * KiB


class OutcomeStatus(str, Enum):
    PENDING = "pending"
    CACHE_HIT = "cache_hit"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"
    FAILED = "failed"
    REJECTED = "rejected"


class ErrorCode:
    CAPACITY = "capacity_exceeded"
    WAITER_LIMIT = "waiter_limit"
    GROUP_LIMIT = "group_limit"
    SHARED_MEMORY_LIMIT = "shared_memory_limit"
    INVALID_RANGE = "invalid_range"
    ORIGIN_UNAVAILABLE = "origin_unavailable"
    ORIGIN_TIMEOUT = "origin_timeout"
    VERSION_MISMATCH = "version_mismatch"
    RANGE_MISMATCH = "range_mismatch"
    CONDITION_MISMATCH = "condition_mismatch"
    CANCELLED = "cancelled"


def canonical_resource(value: str) -> str:
    """Canonicalize a URL while preserving the resource path and sorted query."""
    try:
        parts = urlsplit(value)
        if parts.scheme and parts.netloc:
            query = urlencode(sorted(parse_qsl(parts.query, keep_blank_values=True)))
            path = parts.path or "/"
            return urlunsplit(
                (parts.scheme.lower(), parts.netloc.lower(), path, query, "")
            )
    except ValueError:
        pass
    return value


@dataclass(frozen=True)
class RangeSpec:
    """A single HTTP byte range; ``None`` bounds represent an open range."""

    start: Optional[int] = None
    end: Optional[int] = None
    suffix_length: Optional[int] = None

    @classmethod
    def full(cls) -> "RangeSpec":
        return cls()

    @classmethod
    def parse(cls, header: Optional[str]) -> "RangeSpec":
        if header is None or not header.strip():
            return cls()
        match = re.fullmatch(r"bytes=(\d*)-(\d*)", header.strip())
        if match is None:
            raise ValueError("only a single bytes range is supported")
        start_text, end_text = match.groups()
        if not start_text and not end_text:
            raise ValueError("empty byte range")
        if not start_text:
            suffix_length = int(end_text)
            if suffix_length <= 0:
                raise ValueError("suffix range length must be positive")
            return cls(suffix_length=suffix_length)
        start = int(start_text)
        end = None if not end_text else int(end_text)
        if start < 0 or (end is not None and end < start):
            raise ValueError("invalid byte range")
        return cls(start=start, end=end)

    @property
    def canonical(self) -> str:
        if self.suffix_length is not None:
            return f"bytes=-{self.suffix_length}"
        if self.start is None:
            return "full"
        end = "" if self.end is None else str(self.end)
        return f"bytes={self.start}-{end}"

    def select(self, data: bytes) -> "RangeSlice":
        length = len(data)
        if self.suffix_length is not None:
            selected_length = min(self.suffix_length, length)
            start = length - selected_length
            end = length - 1
        else:
            start = 0 if self.start is None else self.start
            end = length - 1 if self.end is None else min(self.end, length - 1)
        if length == 0 or start >= length or end < start or start < 0:
            raise ValueError("range is not satisfiable")
        return RangeSlice(
            data[start : end + 1],
            start,
            end,
            f"bytes {start}-{end}/{length}",
        )


@dataclass(frozen=True)
class ValidationCondition:
    """Conditional validators that must be part of a coalescing identity."""

    if_none_match: Optional[str] = None
    if_modified_since: Optional[str] = None

    @classmethod
    def from_headers(cls, headers: Optional[Dict[str, str]] = None) -> "ValidationCondition":
        headers = headers or {}
        lowered = {key.lower(): value for key, value in headers.items()}
        return cls(
            if_none_match=lowered.get("if-none-match"),
            if_modified_since=lowered.get("if-modified-since"),
        )

    @property
    def canonical(self) -> str:
        return (
            f"inm={self.if_none_match or ''}|"
            f"ims={self.if_modified_since or ''}"
        )


@dataclass(frozen=True)
class VersionRef:
    version_id: str
    sequence: int = 0

    @property
    def canonical(self) -> str:
        return f"{self.sequence}:{self.version_id}"


UNKNOWN_VERSION = VersionRef("__unknown__", 0)


@dataclass(frozen=True)
class RequestKey:
    """The only legal sharing identity."""

    resource: str
    version: VersionRef = UNKNOWN_VERSION
    range_spec: RangeSpec = field(default_factory=RangeSpec.full)
    condition: ValidationCondition = field(default_factory=ValidationCondition)
    method: str = "GET"

    def identity(self) -> Tuple[str, str, str, str, str]:
        return (
            self.method.upper(),
            canonical_resource(self.resource),
            self.version.canonical,
            self.range_spec.canonical,
            self.condition.canonical,
        )

    def digest(self) -> str:
        raw = "|".join(self.identity())
        return "key-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]

    @property
    def resource_key(self) -> str:
        return canonical_resource(self.resource)


@dataclass
class Request:
    request_id: str
    client_id: str
    region: str
    key: RequestKey
    arrived_at_ms: int
    headers: Dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RangeSlice:
    data: bytes
    start: int
    end: int
    content_range: str


@dataclass(frozen=True)
class ObjectVersion:
    version_id: str
    sequence: int
    etag: str
    data: bytes
    last_modified: str = "2026-12-10T00:00:00Z"

    def response_for(
        self,
        key: RequestKey,
        *,
        status: int = 200,
    ) -> "OriginResponse":
        if key.range_spec.canonical == "full":
            return OriginResponse(
                status=status,
                resource=key.resource_key,
                version=VersionRef(self.version_id, self.sequence),
                etag=self.etag,
                data=self.data,
                requested_range=None,
                last_modified=self.last_modified,
            )
        slice_ = key.range_spec.select(self.data)
        return OriginResponse(
            status=206,
            resource=key.resource_key,
            version=VersionRef(self.version_id, self.sequence),
            etag=self.etag,
            data=slice_.data,
            requested_range=key.range_spec,
            actual_range=slice_,
            last_modified=self.last_modified,
        )


@dataclass
class OriginResponse:
    status: int
    resource: str
    version: VersionRef
    etag: str
    data: bytes
    requested_range: Optional[RangeSpec]
    actual_range: Optional[RangeSlice] = None
    last_modified: str = ""

    @property
    def is_full(self) -> bool:
        return self.requested_range is None

    @property
    def byte_count(self) -> int:
        return len(self.data)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status,
            "resource": self.resource,
            "version": self.version.version_id,
            "version_sequence": self.version.sequence,
            "etag": self.etag,
            "bytes": self.byte_count,
            "range": self.requested_range.canonical if self.requested_range else "full",
            "content_range": self.actual_range.content_range if self.actual_range else None,
            "checksum": hashlib.crc32(self.data) & 0xFFFFFFFF,
        }


class OriginFailure(RuntimeError):
    def __init__(self, code: str, message: str, *, retryable: bool = True):
        super().__init__(message)
        self.code = code
        self.retryable = retryable


@dataclass
class Outcome:
    request_id: str
    status: OutcomeStatus
    latency_ms: float = 0.0
    response: Optional[OriginResponse] = None
    error_code: Optional[str] = None
    error_message: str = ""
    group_id: Optional[str] = None
    origin_query_id: Optional[str] = None
    served_by: str = "origin"
    region: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "request_id": self.request_id,
            "status": self.status.value,
            "latency_ms": round(self.latency_ms, 3),
            "error_code": self.error_code,
            "error_message": self.error_message,
            "group_id": self.group_id,
            "origin_query_id": self.origin_query_id,
            "served_by": self.served_by,
            "region": self.region,
            "response": self.response.to_dict() if self.response else None,
        }


@dataclass
class OriginQueryRecord:
    query_id: str
    group_id: str
    key_digest: str
    identity: Tuple[str, str, str, str, str]
    region: str
    started_at_ms: int
    finished_at_ms: Optional[int] = None
    status: str = "running"
    bytes_received: int = 0
    attempt: int = 1
    canceled: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "group_id": self.group_id,
            "key_digest": self.key_digest,
            "identity": list(self.identity),
            "region": self.region,
            "started_at_ms": self.started_at_ms,
            "finished_at_ms": self.finished_at_ms,
            "status": self.status,
            "bytes_received": self.bytes_received,
            "attempt": self.attempt,
            "canceled": self.canceled,
        }


@dataclass(frozen=True)
class Config:
    max_waiters_per_group: int = 32
    max_total_waiters: int = 512
    max_active_groups: int = 256
    max_shared_response_bytes: int = 16 * MiB
    max_cache_entries: int = 256
    max_cache_bytes: int = 64 * MiB
    cache_ttl_ms: int = 30_000
    hit_base_latency_ms: float = 2.0
    hit_coalescer_overhead_ms: float = 0.08
    convergence_deadline_ms: int = 5_000
    p99_increase_limit_ratio: float = 0.10
    origin_query_ratio_limit: float = 1.20
    recovery_stagger_step_ms: int = 25
    circuit_failure_threshold: int = 3
    circuit_open_ms: int = 1_000
    abort_empty_origin_groups: bool = True

    def __post_init__(self) -> None:
        positive = {
            "max_waiters_per_group": self.max_waiters_per_group,
            "max_total_waiters": self.max_total_waiters,
            "max_active_groups": self.max_active_groups,
            "max_shared_response_bytes": self.max_shared_response_bytes,
            "max_cache_entries": self.max_cache_entries,
            "max_cache_bytes": self.max_cache_bytes,
            "cache_ttl_ms": self.cache_ttl_ms,
            "convergence_deadline_ms": self.convergence_deadline_ms,
            "circuit_open_ms": self.circuit_open_ms,
        }
        for name, value in positive.items():
            if value <= 0:
                raise ValueError(f"{name} must be positive")
        if not 0.0 < self.p99_increase_limit_ratio < 1.0:
            raise ValueError("p99_increase_limit_ratio must be in (0, 1)")
        if self.origin_query_ratio_limit < 1.0:
            raise ValueError("origin_query_ratio_limit must be >= 1")
        if self.max_waiters_per_group > self.max_total_waiters:
            raise ValueError("per-group waiter limit cannot exceed global waiter limit")


def percentile(values: List[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * ratio
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(ordered[lower])
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight
