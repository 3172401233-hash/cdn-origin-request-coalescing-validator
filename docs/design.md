# Design Notes

## 1. Problem model

The validator models a CDN request path with four logical layers:

1. Regional clients produce `Request` events with `region`, time and a strict key.
2. Edge/local cache performs exact lookup and safe full-object range slicing.
3. Origin Shield coalesces cache misses into one `Group` per strict key.
4. Deterministic origin returns versioned full or range responses, failures and recovery events.

Time is integer milliseconds and advances through a priority queue. This makes race
ordering, cancellation timing and the five-second convergence gate reproducible.

## 2. Strict coalescing key

The sharing identity is:

```text
(method, canonical_url, version_sequence/version_id, range_canonical, condition_canonical)
```

URL canonicalization sorts query parameters and removes fragments. Range headers are
parsed into closed, open and suffix forms. Conditional headers are retained because
`If-None-Match` and `If-Modified-Since` can change the origin result.

A group is created only after an exact cache miss. A compatible subscriber joins the
existing group. A response is validated against the key before fan-out:

- requested and returned version sequences match;
- full key receives a full `200` response;
- range key receives a `206` response with the same canonical range;
- payload bytes equal the deterministic origin bytes selected by the range.

Any validation failure is recorded as a safety violation and is not cached.

## 3. State transitions

```text
Request
  ├─ cache hit ───────────────► CACHE_HIT
  ├─ capacity rejected ───────► REJECTED
  └─ strict miss
       ├─ create Group + OriginCall ──► PENDING
       ├─ join existing Group ────────► PENDING
       │
       ├─ subscriber cancel
       │    ├─ other waiters remain ─► CANCELLED for that subscriber only
       │    └─ last waiter leaves ───► abort OriginCall, remove Group
       │
       ├─ origin success
       │    ├─ validate dimensions
       │    ├─ charge shared-byte budget
       │    ├─ publish versioned cache entry
       │    └─ fan out immutable response to current subscribers
       └─ origin failure
            ├─ deliver FAILED to current exact-group subscribers
            ├─ remove group and waiter counts
            └─ do not write cache or negative result
```

The normal completion path snapshots the subscriber list before delivery, removes
waiter registry counts for every subscriber, deletes the active group and releases the
transient shared-response charge. The bytes remain accounted by the cache budget when
the response is published.

## 4. Cache and range semantics

Exact range responses are stored under their full strict key. Full objects are indexed
by `(resource, version canonical)` for local range slicing.

A range request can therefore be served from a cached full object without an origin
call. This does not merge an in-flight range group with an in-flight full group: the
local slice happens only after the complete object is already safely cached.

Cache entries carry version sequence numbers and TTLs. LRU eviction and byte/entry
budgets are enforced during insertion. `advance_version` can remove older generations
after a control-plane purge or switch.

## 5. Bounded resources

`WaiterRegistry` enforces both per-group and global waiter counts. `ByteBudget` enforces
shared-response and cache byte limits with current and high-water values.

Capacity failures are request-local:

- a new waiter beyond a group/global limit receives `REJECTED`;
- an oversized completed response fails its group with `shared_memory_limit`;
- cancellation removes the waiter and frees its count immediately.

The acceptance report records high-water marks so the limits are not merely config
values.

## 6. Recovery storm control

The unsafe plane lets twelve regions independently retry after recovery and reproduces
the second wave. The safe plane uses two complementary mechanisms:

1. simultaneous retries with the same strict key join one active group;
2. staggered retries use deterministic region ordering and a fixed step, allowing the
   first fetch or completed cache to absorb later requests.

In the dedicated recovery campaign, eight staggered regions produce one recovery query
and six simultaneous regions produce one recovery query. In the integrated campaign, a
late range retry can be served by a locally cached full object, producing zero additional
origin queries.

## 7. Acceptance gates

`run_acceptance(quick=False)` executes seven campaigns and compares the safe plane with
the legacy URL-only plane. The aggregate gate requires:

- every campaign check passes;
- zero engine safety violations;
- maximum convergence time at or below 5000 ms;
- modeled cache-hit P99 ratio at or below `1.10`;
- origin query ratio at or below `1.20` of the explicit baseline plan;
- one recovery query per coordinated regional wave;
- all resource high-water marks within configured limits;
- unaffected objects remain cache hits;
- the legacy plane reproduces version, range and recovery-storm violations.

## 8. Production implementation boundary

This repository is a deterministic protocol validator, not a production CDN process.
To port the design:

- replace `VirtualClock` with the real event loop and deadlines;
- replace in-memory bytes with streaming chunks and per-subscriber bounded queues;
- propagate request `AbortSignal` to the origin fetch only for the shared leader;
- use reference counts so one client cancellation does not abort a shared fetch while
  other compatible waiters exist;
- add real circuit breakers, half-open probes, jittered backoff and cross-region shield
  coordination;
- replace modeled P99 costs with load-test measurements;
- preserve the five-tuple key, version fencing and response dimension validation as
  mandatory invariants.
