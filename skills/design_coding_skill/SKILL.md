---
name: design_coding_skill
description: Object-oriented / low-level design in code for senior and architect interviews — designing class APIs and stateful components (transactional and versioned KV stores, snapshot iterators, LRU/TTL caches, rate limiters, blocking queues, CIDR firewalls, consistent hashing), concurrency, and the scale-out follow-up questions. Read this skill when the problem says "design / implement a class / service / store / cache / limiter" or asks about thread safety, persistence or distribution.
---

# Design Coding Skill

For "implement a component" problems the interviewer grades **API design, invariants, correctness under sequences of operations, and how you reason about scale** — more than raw algorithmic cleverness.

Tested reference implementations live in [`reference_designs.py`](reference_designs.py). Use them as reference only: never `%run` or import the file. Rebuild the solution step by step in notebook cells with the candidate (see `interview_workflow_skill`). The user runs the cells.

## Approach for any design-in-code problem

1. **Operations & semantics.** List every operation with signature and exact semantics, including the awkward cases: get of missing key, delete inside a transaction, commit with nothing open, capacity 0, duplicate timestamps.
2. **Data model + invariants.** Choose the core structures and write the invariant down as a comment (`# Invariant: keys in _items are ordered least- to most-recently used`).
3. **Complexity per operation.** State it in a table; the interviewer will ask.
4. **Implement the single-threaded version**, with injected clock (`clock: Callable[[], float] = time.monotonic`).
5. **Try a sequence of operations** in the next cell (state bugs appear across calls). The user runs it; fix and redo. Formal tests only if asked.
6. **Then harden:** thread safety, memory bounds, persistence, distribution (checklist below).

## Problem catalogue

| Problem | Core idea | Complexity | Reference |
|---|---|---|---|
| KV store with nested `begin/commit/rollback` | Committed dict + stack of write-set layers; tombstone sentinel for deletes | get O(depth), set O(1), commit O(layer) | `TransactionalKVStore` |
| Time-based / versioned KV (`get(key, ts)`) | Per-key sorted timestamps + `bisect_right` | put O(1) amortised, get O(log n) | `VersionedKVStore` |
| Collection with snapshot iterators | Version counter; entries carry added/removed versions | add/remove O(1), iterate O(n) | `SnapshotSet` |
| LRU cache (+ TTL) | `OrderedDict.move_to_end` / `popitem(last=False)`; lazy expiry | O(1) | `LRUCache` |
| Rate limiter | Token bucket (bursty) or sliding-window log (exact) per client | O(1) amortised | `TokenBucketRateLimiter`, `SlidingWindowRateLimiter` |
| Producer/consumer queue | `Lock` + two `Condition`s with `wait_for` | O(1) | `BoundedBlockingQueue` |
| Firewall / IP allow-deny rules | Ordered CIDR rules, first match wins; scale with bit-trie / range bisect | O(rules) | `Firewall` |
| Sharding / partition assignment | Consistent hash ring with virtual nodes | O(log(N·v)) | `ConsistentHashRing` |

Other frequently asked variants and the structure to reach for:

* **Hit counter / "events in last 5 minutes"** → circular buffer of (bucket_ts, count) or deque of timestamps.
* **Task scheduler / delayed jobs** → min-heap keyed by run time + worker thread with `Condition.wait(timeout)`.
* **In-memory file system / path store** → trie of path segments, dict of children per node.
* **Iterator problems** (flatten nested, peeking, interleave, range-merge) → explicit stack/heap state, `__iter__` returning `self`, `__next__` raising `StopIteration`.
* **Log / metrics aggregator** → dict of counters + periodic snapshot; heap for top-k.
* **Spreadsheet with formulas** → dependency graph + topological recomputation; detect cycles (see `algorithms_skill`).

## Pitfalls that cost points

* **Deleted vs. None.** Use a private sentinel (`_MISSING = object()`) for tombstones so a stored `None` is not confused with deletion.
* **Generator laziness.** A generator's body runs only on the first `next()`; state you mean to capture at `iter()` time (snapshot version, size) must be captured in a non-generator `__iter__` that returns an inner generator.
* **Mutating a dict while iterating** raises `RuntimeError` — iterate over `list(d.items())`.
* **Wall clock in logic.** Use `time.monotonic` for durations; inject the clock for tests.
* **Lock scope.** Hold the lock for the full read-modify-write; never call user callbacks or do I/O while holding it.
* **`Condition.wait` must be in a loop** (or use `wait_for`) — spurious wake-ups happen.
* **Unbounded growth.** Per-client maps in rate limiters, version histories, caches: say how entries are evicted.

## Architect extension checklist

Use this to answer "how would you take this to production / at Databricks scale?" — pick the 2–3 most relevant, don't recite all.

* **Concurrency:** coarse lock → lock striping (shard by `hash(key) % N`) → lock-free / optimistic concurrency (version check + retry, like Delta's optimistic commit protocol).
* **Durability:** write-ahead log (append, fsync) + periodic snapshot/checkpoint; replay log on restart. Same pattern as the Delta transaction log (JSON commits + Parquet checkpoints).
* **Isolation:** MVCC — readers pin a version, writers append new versions; GC versions older than the oldest active reader (cf. `VACUUM` retention).
* **Distribution:** partition by key (consistent hashing), replicate for availability, leader per partition; discuss consistency (linearizable vs eventual) and the CAP trade-off explicitly.
* **Memory bounds:** eviction policy, spill to disk, approximate structures (Bloom filter, Count-Min, HyperLogLog).
* **Distributed rate limiting:** central store with atomic increments vs local buckets with periodic sync — trade accuracy for latency.
* **Observability:** counters (hits, misses, evictions, rejections), latency histograms, structured logs with request ids.
* **API evolution:** version the interface, keep old behaviour behind defaults, make operations idempotent so retries are safe.
* **Testing:** deterministic clock, property-based sequences (random ops vs a simple model implementation), concurrency stress test with many threads + invariant check.
