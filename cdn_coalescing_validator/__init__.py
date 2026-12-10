"""Deterministic CDN origin coalescing safety validator."""

from .model import (
    Config,
    Outcome,
    OutcomeStatus,
    RangeSpec,
    Request,
    RequestKey,
    ValidationCondition,
    VersionRef,
    canonical_resource,
)
from .engine import CoalescingEngine, Subscription
from .origin import DeterministicOrigin
from .cache import VersionedCache
from .scenario import run_acceptance

__version__ = "1.0.0"

__all__ = [
    "Config",
    "CoalescingEngine",
    "DeterministicOrigin",
    "Outcome",
    "OutcomeStatus",
    "RangeSpec",
    "Request",
    "RequestKey",
    "Subscription",
    "ValidationCondition",
    "VersionedCache",
    "VersionRef",
    "canonical_resource",
    "run_acceptance",
]
