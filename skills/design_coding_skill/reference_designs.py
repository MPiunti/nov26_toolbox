"""Reference implementations for object-oriented / low-level design interview problems.

Standard-library only, clock injected for deterministic tests, thread-safe where the
problem implies concurrent callers. Run `python reference_designs.py` (or the file in
a notebook cell) -> "all design tests passed".
"""

from __future__ import annotations

import bisect
import hashlib
import ipaddress
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from typing import Callable, Generic, Hashable, Iterator, TypeVar

K = TypeVar("K", bound=Hashable)
V = TypeVar("V")
Clock = Callable[[], float]

_MISSING = object()   # sentinel: distinguishes "deleted" from "stored None"


# --------------------------------------------------------------------------- #
# 1. Key-value store with nested transactions (BEGIN / COMMIT / ROLLBACK)
# --------------------------------------------------------------------------- #
class TransactionalKVStore(Generic[K, V]):
    """In-memory KV store with nested transactions.

    Design: committed state in a dict + a stack of write-sets (overlay layers).
    Reads walk the stack top-down, so a read costs O(depth); begin/rollback are O(1),
    commit merges the top layer into the one below (O(size of layer)).
    """

    def __init__(self) -> None:
        self._data: dict[K, V] = {}
        self._layers: list[dict[K, object]] = []   # each maps key -> value or _MISSING

    def get(self, key: K) -> V | None:
        for layer in reversed(self._layers):
            if key in layer:
                value = layer[key]
                return None if value is _MISSING else value  # type: ignore[return-value]
        return self._data.get(key)

    def set(self, key: K, value: V) -> None:
        self._write(key, value)

    def delete(self, key: K) -> None:
        self._write(key, _MISSING)

    def begin(self) -> None:
        self._layers.append({})

    def commit(self) -> None:
        """Commit the innermost transaction into its parent (or into the store)."""
        if not self._layers:
            raise RuntimeError("no active transaction")
        top = self._layers.pop()
        if self._layers:
            self._layers[-1].update(top)
        else:
            for key, value in top.items():
                if value is _MISSING:
                    self._data.pop(key, None)
                else:
                    self._data[key] = value  # type: ignore[assignment]

    def rollback(self) -> None:
        if not self._layers:
            raise RuntimeError("no active transaction")
        self._layers.pop()

    def _write(self, key: K, value: object) -> None:
        if self._layers:
            self._layers[-1][key] = value
        elif value is _MISSING:
            self._data.pop(key, None)
        else:
            self._data[key] = value  # type: ignore[assignment]


# --------------------------------------------------------------------------- #
# 2. Time-versioned KV store (get value as of a timestamp / MVCC-lite)
# --------------------------------------------------------------------------- #
class VersionedKVStore(Generic[K, V]):
    """Stores every version; get(key, at) returns the latest value with ts <= at.

    Design: per key, parallel sorted lists of timestamps and values -> O(log n) reads.
    Timestamps per key must be non-decreasing on write (append-only log semantics).
    This is the core idea behind Delta Lake time travel and MVCC snapshots.
    """

    def __init__(self) -> None:
        self._ts: dict[K, list[float]] = {}
        self._vals: dict[K, list[V]] = {}

    def put(self, key: K, value: V, ts: float) -> None:
        times = self._ts.setdefault(key, [])
        if times and ts < times[-1]:
            raise ValueError("timestamps must be non-decreasing per key")
        times.append(ts)
        self._vals.setdefault(key, []).append(value)

    def get(self, key: K, at: float | None = None) -> V | None:
        times = self._ts.get(key)
        if not times:
            return None
        if at is None:
            return self._vals[key][-1]
        i = bisect.bisect_right(times, at) - 1
        return self._vals[key][i] if i >= 0 else None


# --------------------------------------------------------------------------- #
# 3. Set with snapshot iterators (iteration unaffected by later writes)
# --------------------------------------------------------------------------- #
class SnapshotSet(Generic[K]):
    """Set whose iterators see the contents as of iterator creation.

    Design: every element keeps (added_version, removed_version). An iterator captures
    the current version and yields elements alive at that version. O(1) add/remove,
    no copying on snapshot. Garbage collection of dead entries is a follow-up
    (track the oldest live snapshot, purge entries removed before it).
    """

    @dataclass
    class _Entry:
        added: int
        removed: int | None = None

    def __init__(self) -> None:
        self._version = 0
        self._history: dict[K, list[SnapshotSet._Entry]] = {}

    def add(self, item: K) -> bool:
        if item in self:
            return False
        self._version += 1
        self._history.setdefault(item, []).append(self._Entry(self._version))
        return True

    def remove(self, item: K) -> bool:
        if item not in self:
            return False
        self._version += 1
        self._history[item][-1].removed = self._version
        return True

    def __contains__(self, item: object) -> bool:
        entries = self._history.get(item)  # type: ignore[arg-type]
        return bool(entries) and entries[-1].removed is None

    def __iter__(self) -> Iterator[K]:
        # Not a generator itself: a generator body only runs on the first next(), which
        # would capture the version too late. Capture snapshot + key list eagerly here.
        snapshot = self._version
        candidates = list(self._history.items())
        return (
            item for item, entries in candidates
            if any(e.added <= snapshot and (e.removed is None or e.removed > snapshot) for e in entries)
        )


# --------------------------------------------------------------------------- #
# 4. LRU cache with optional TTL
# --------------------------------------------------------------------------- #
class LRUCache(Generic[K, V]):
    """Fixed-capacity LRU with per-entry TTL. get/put O(1). Thread-safe."""

    def __init__(self, capacity: int, ttl: float | None = None, clock: Clock = time.monotonic) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity, self._ttl, self._clock = capacity, ttl, clock
        self._items: OrderedDict[K, tuple[V, float]] = OrderedDict()   # key -> (value, expires_at)
        self._lock = threading.Lock()

    def get(self, key: K) -> V | None:
        with self._lock:
            entry = self._items.get(key)
            if entry is None:
                return None
            value, expires_at = entry
            if self._clock() >= expires_at:
                del self._items[key]                # lazy expiry on read
                return None
            self._items.move_to_end(key)
            return value

    def put(self, key: K, value: V) -> None:
        with self._lock:
            expires_at = self._clock() + self._ttl if self._ttl is not None else float("inf")
            self._items[key] = (value, expires_at)
            self._items.move_to_end(key)
            if len(self._items) > self._capacity:
                self._items.popitem(last=False)     # evict least recently used

    def __len__(self) -> int:
        return len(self._items)


# --------------------------------------------------------------------------- #
# 5. Rate limiters
# --------------------------------------------------------------------------- #
class TokenBucketRateLimiter:
    """Token bucket: allows bursts up to `capacity`, refills at `rate` tokens/sec. Thread-safe, O(1)."""

    def __init__(self, capacity: float, rate: float, clock: Clock = time.monotonic) -> None:
        self._capacity, self._rate, self._clock = capacity, rate, clock
        self._tokens = capacity
        self._last = clock()
        self._lock = threading.Lock()

    def allow(self, cost: float = 1.0) -> bool:
        with self._lock:
            now = self._clock()
            self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
            self._last = now
            if self._tokens >= cost:
                self._tokens -= cost
                return True
            return False


class SlidingWindowRateLimiter:
    """At most `limit` events per `window` seconds per client (exact sliding log). O(1) amortised."""

    def __init__(self, limit: int, window: float, clock: Clock = time.monotonic) -> None:
        self._limit, self._window, self._clock = limit, window, clock
        self._events: dict[Hashable, deque[float]] = {}
        self._lock = threading.Lock()

    def allow(self, client: Hashable) -> bool:
        with self._lock:
            now = self._clock()
            log = self._events.setdefault(client, deque())
            while log and log[0] <= now - self._window:
                log.popleft()
            if len(log) < self._limit:
                log.append(now)
                return True
            return False


# --------------------------------------------------------------------------- #
# 6. Bounded blocking queue (producer / consumer)
# --------------------------------------------------------------------------- #
class BoundedBlockingQueue(Generic[V]):
    """Thread-safe FIFO with capacity; put blocks when full, take blocks when empty."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._items: deque[V] = deque()
        self._lock = threading.Lock()
        self._not_full = threading.Condition(self._lock)
        self._not_empty = threading.Condition(self._lock)

    def put(self, item: V, timeout: float | None = None) -> bool:
        with self._not_full:
            if not self._not_full.wait_for(lambda: len(self._items) < self._capacity, timeout):
                return False
            self._items.append(item)
            self._not_empty.notify()
            return True

    def take(self, timeout: float | None = None) -> V | None:
        with self._not_empty:
            if not self._not_empty.wait_for(lambda: self._items, timeout):
                return None
            item = self._items.popleft()
            self._not_full.notify()
            return item

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)


# --------------------------------------------------------------------------- #
# 7. Firewall / CIDR rule matching (first match wins)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class FirewallRule:
    action: str                       # "ALLOW" | "DENY"
    network: ipaddress.IPv4Network


class Firewall:
    """Ordered CIDR rules, first match wins, default deny.

    O(rules) per lookup — fine for hundreds of rules. Follow-up for scale: a binary
    trie over address bits (longest-prefix match) or precomputed disjoint ranges + bisect.
    """

    def __init__(self, rules: list[tuple[str, str]], default: str = "DENY") -> None:
        self._rules = [FirewallRule(a.upper(), ipaddress.ip_network(c, strict=False)) for a, c in rules]
        self._default = default

    def check(self, ip: str) -> str:
        addr = ipaddress.ip_address(ip)
        for rule in self._rules:
            if addr in rule.network:
                return rule.action
        return self._default


# --------------------------------------------------------------------------- #
# 8. Consistent hashing ring (sharding / partition assignment)
# --------------------------------------------------------------------------- #
class ConsistentHashRing:
    """Maps keys to nodes; adding/removing a node remaps only ~1/N of keys.

    Virtual nodes smooth the distribution. Lookup O(log(N * vnodes)).
    """

    def __init__(self, nodes: list[str] | None = None, vnodes: int = 100) -> None:
        self._vnodes = vnodes
        self._ring: list[int] = []
        self._owner: dict[int, str] = {}
        for n in nodes or []:
            self.add_node(n)

    @staticmethod
    def _hash(key: str) -> int:
        return int.from_bytes(hashlib.md5(key.encode()).digest()[:8], "big")

    def add_node(self, node: str) -> None:
        for i in range(self._vnodes):
            h = self._hash(f"{node}#{i}")
            bisect.insort(self._ring, h)
            self._owner[h] = node

    def remove_node(self, node: str) -> None:
        for i in range(self._vnodes):
            h = self._hash(f"{node}#{i}")
            self._ring.remove(h)
            del self._owner[h]

    def node_for(self, key: str) -> str:
        if not self._ring:
            raise LookupError("ring is empty")
        i = bisect.bisect(self._ring, self._hash(key)) % len(self._ring)
        return self._owner[self._ring[i]]


# --------------------------------------------------------------------------- #
# Self-tests
# --------------------------------------------------------------------------- #
@dataclass
class FakeClock:
    now: float = 0.0

    def __call__(self) -> float:
        return self.now


def _run_tests() -> None:
    # 1. transactions
    kv: TransactionalKVStore[str, int] = TransactionalKVStore()
    kv.set("a", 1)
    kv.begin(); kv.set("a", 2); kv.begin(); kv.delete("a")
    assert kv.get("a") is None
    kv.rollback()
    assert kv.get("a") == 2
    kv.commit()
    assert kv.get("a") == 2
    kv.begin(); kv.set("b", 5); kv.rollback()
    assert kv.get("b") is None
    try:
        kv.commit()
        raise AssertionError("commit without begin should fail")
    except RuntimeError:
        pass

    # 2. versioned
    vs: VersionedKVStore[str, str] = VersionedKVStore()
    vs.put("k", "v1", 10); vs.put("k", "v2", 20)
    assert vs.get("k", 5) is None and vs.get("k", 10) == "v1" and vs.get("k", 15) == "v1"
    assert vs.get("k", 25) == "v2" and vs.get("k") == "v2" and vs.get("missing") is None

    # 3. snapshot set
    ss: SnapshotSet[int] = SnapshotSet()
    ss.add(1); ss.add(2)
    it = iter(ss)
    ss.remove(1); ss.add(3)
    assert sorted(it) == [1, 2]
    assert sorted(ss) == [2, 3]
    ss.add(1)
    assert 1 in ss and sorted(ss) == [1, 2, 3]

    # 4. LRU + TTL
    clock = FakeClock()
    cache: LRUCache[str, int] = LRUCache(2, ttl=10, clock=clock)
    cache.put("a", 1); cache.put("b", 2); cache.get("a"); cache.put("c", 3)
    assert cache.get("b") is None and cache.get("a") == 1 and cache.get("c") == 3
    clock.now = 10
    assert cache.get("a") is None

    # 5. rate limiters
    clock = FakeClock()
    tb = TokenBucketRateLimiter(capacity=2, rate=1, clock=clock)
    assert tb.allow() and tb.allow() and not tb.allow()
    clock.now = 1
    assert tb.allow() and not tb.allow()
    sw = SlidingWindowRateLimiter(limit=2, window=10, clock=clock)
    assert sw.allow("u") and sw.allow("u") and not sw.allow("u") and sw.allow("other")
    clock.now = 11.1
    assert sw.allow("u")

    # 6. blocking queue under concurrency
    q: BoundedBlockingQueue[int] = BoundedBlockingQueue(3)
    received: list[int] = []

    def consumer() -> None:
        for _ in range(100):
            received.append(q.take())  # type: ignore[arg-type]

    t = threading.Thread(target=consumer)
    t.start()
    for i in range(100):
        q.put(i)
    t.join(timeout=5)
    assert received == list(range(100))
    assert q.take(timeout=0.01) is None

    # 7. firewall
    fw = Firewall([("ALLOW", "10.0.0.0/8"), ("DENY", "10.1.0.0/16"), ("ALLOW", "192.168.1.0/24")])
    assert fw.check("10.1.2.3") == "ALLOW"           # first match wins
    assert fw.check("192.168.1.42") == "ALLOW"
    assert fw.check("8.8.8.8") == "DENY"

    # 8. consistent hashing
    ring = ConsistentHashRing(["n1", "n2", "n3"])
    keys = [f"key{i}" for i in range(1000)]
    before = {k: ring.node_for(k) for k in keys}
    ring.add_node("n4")
    moved = sum(before[k] != ring.node_for(k) for k in keys)
    assert 100 < moved < 400, moved                     # ~1/4 of keys move
    assert all(ring.node_for(k) in {before[k], "n4"} for k in keys)

    print("all design tests passed")


if __name__ == "__main__":
    _run_tests()
