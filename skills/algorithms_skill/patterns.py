"""Reference templates for common interview algorithm patterns.

Every function is self-contained, standard-library only, and covered by the
self-tests at the bottom. Run this file (or paste it into a notebook cell) to
verify: `python patterns.py` -> "all pattern tests passed".
"""

from __future__ import annotations

import heapq
from bisect import bisect_left
from collections import Counter, defaultdict, deque
from functools import cache
from typing import Callable, Hashable, Iterable, Iterator, Sequence


# --------------------------------------------------------------------------- #
# Hashing
# --------------------------------------------------------------------------- #
def two_sum(nums: Sequence[int], target: int) -> tuple[int, int] | None:
    """Indices (i, j), i < j, with nums[i] + nums[j] == target. O(n)."""
    seen: dict[int, int] = {}
    for j, x in enumerate(nums):
        if target - x in seen:
            return seen[target - x], j
        seen[x] = j
    return None


def group_anagrams(words: Iterable[str]) -> list[list[str]]:
    """Group words that are anagrams of each other. O(n * k log k)."""
    groups: dict[str, list[str]] = defaultdict(list)
    for w in words:
        groups["".join(sorted(w))].append(w)
    return list(groups.values())


# --------------------------------------------------------------------------- #
# Two pointers / sliding window
# --------------------------------------------------------------------------- #
def longest_unique_substring(s: str) -> int:
    """Length of the longest substring without repeated chars. O(n)."""
    last: dict[str, int] = {}
    best = left = 0
    for right, ch in enumerate(s):
        if last.get(ch, -1) >= left:          # ch repeated inside the window
            left = last[ch] + 1
        last[ch] = right
        best = max(best, right - left + 1)
    return best


def min_window_with_sum(nums: Sequence[int], target: int) -> int:
    """Shortest contiguous subarray (non-negative nums) with sum >= target; 0 if none. O(n)."""
    best = len(nums) + 1
    window = left = 0
    for right, x in enumerate(nums):
        window += x
        while window >= target:
            best = min(best, right - left + 1)
            window -= nums[left]
            left += 1
    return 0 if best > len(nums) else best


# --------------------------------------------------------------------------- #
# Prefix sums
# --------------------------------------------------------------------------- #
def count_subarrays_with_sum(nums: Sequence[int], k: int) -> int:
    """Number of contiguous subarrays summing to k (any sign). O(n)."""
    counts = Counter({0: 1})
    running = total = 0
    for x in nums:
        running += x
        total += counts[running - k]
        counts[running] += 1
    return total


# --------------------------------------------------------------------------- #
# Intervals
# --------------------------------------------------------------------------- #
def merge_intervals(intervals: Iterable[Sequence[int]]) -> list[list[int]]:
    """Merge overlapping closed intervals. O(n log n)."""
    merged: list[list[int]] = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return merged


def min_meeting_rooms(intervals: Iterable[Sequence[int]]) -> int:
    """Max number of overlapping half-open intervals [start, end). O(n log n)."""
    ends: list[int] = []
    for start, end in sorted(intervals):
        if ends and ends[0] <= start:          # reuse the room that frees first
            heapq.heapreplace(ends, end)
        else:
            heapq.heappush(ends, end)
    return len(ends)


# --------------------------------------------------------------------------- #
# Binary search
# --------------------------------------------------------------------------- #
def first_true(lo: int, hi: int, pred: Callable[[int], bool]) -> int:
    """Smallest x in [lo, hi) with pred(x) True (pred monotone F..F T..T); hi if none."""
    while lo < hi:
        mid = (lo + hi) // 2
        if pred(mid):
            hi = mid
        else:
            lo = mid + 1
    return lo


def search_rotated(nums: Sequence[int], target: int) -> int:
    """Index of target in a rotated sorted array of distinct ints, -1 if absent. O(log n)."""
    lo, hi = 0, len(nums) - 1
    while lo <= hi:
        mid = (lo + hi) // 2
        if nums[mid] == target:
            return mid
        if nums[lo] <= nums[mid]:              # left half sorted
            if nums[lo] <= target < nums[mid]:
                hi = mid - 1
            else:
                lo = mid + 1
        else:                                  # right half sorted
            if nums[mid] < target <= nums[hi]:
                lo = mid + 1
            else:
                hi = mid - 1
    return -1


# --------------------------------------------------------------------------- #
# Heaps / top-k / k-way merge
# --------------------------------------------------------------------------- #
def top_k_frequent(items: Iterable[Hashable], k: int) -> list[Hashable]:
    """k most frequent items, most frequent first. O(n log k)."""
    return [item for item, _ in Counter(items).most_common(k)]


def merge_sorted(iterables: Iterable[Iterable[int]]) -> Iterator[int]:
    """Lazily merge sorted iterables. O(N log k) — the external-sort merge step."""
    heap: list[tuple[int, int, Iterator[int]]] = []
    for idx, it in enumerate(map(iter, iterables)):
        first = next(it, None)
        if first is not None:
            heap.append((first, idx, it))      # idx breaks ties, iterators never compared
    heapq.heapify(heap)
    while heap:
        value, idx, it = heap[0]
        yield value
        nxt = next(it, None)
        if nxt is None:
            heapq.heappop(heap)
        else:
            heapq.heapreplace(heap, (nxt, idx, it))


class RunningMedian:
    """Median of a stream. add O(log n), median O(1)."""

    def __init__(self) -> None:
        self._low: list[int] = []    # max-heap (negated): lower half
        self._high: list[int] = []   # min-heap: upper half
        # Invariant: len(low) == len(high) or len(low) == len(high) + 1

    def add(self, x: int) -> None:
        heapq.heappush(self._low, -x)
        heapq.heappush(self._high, -heapq.heappop(self._low))
        if len(self._high) > len(self._low):
            heapq.heappush(self._low, -heapq.heappop(self._high))

    def median(self) -> float:
        if not self._low:
            raise ValueError("median of empty stream")
        if len(self._low) > len(self._high):
            return float(-self._low[0])
        return (-self._low[0] + self._high[0]) / 2


# --------------------------------------------------------------------------- #
# Graphs
# --------------------------------------------------------------------------- #
Graph = dict[Hashable, list[Hashable]]


def bfs_shortest_path(graph: Graph, start: Hashable, goal: Hashable) -> list[Hashable] | None:
    """Shortest path (fewest edges) in an unweighted graph. O(V + E)."""
    parent: dict[Hashable, Hashable | None] = {start: None}
    queue = deque([start])
    while queue:
        node = queue.popleft()
        if node == goal:
            path = []
            while node is not None:
                path.append(node)
                node = parent[node]
            return path[::-1]
        for nxt in graph.get(node, []):
            if nxt not in parent:
                parent[nxt] = node
                queue.append(nxt)
    return None


def count_islands(grid: list[list[str]]) -> int:
    """Number of 4-connected '1' regions. O(rows * cols). Does not mutate input."""
    rows, cols = len(grid), len(grid[0]) if grid else 0
    seen: set[tuple[int, int]] = set()
    islands = 0
    for r in range(rows):
        for c in range(cols):
            if grid[r][c] != "1" or (r, c) in seen:
                continue
            islands += 1
            stack = [(r, c)]                   # iterative DFS: no recursion limit
            seen.add((r, c))
            while stack:
                cr, cc = stack.pop()
                for nr, nc in ((cr + 1, cc), (cr - 1, cc), (cr, cc + 1), (cr, cc - 1)):
                    if 0 <= nr < rows and 0 <= nc < cols and grid[nr][nc] == "1" and (nr, nc) not in seen:
                        seen.add((nr, nc))
                        stack.append((nr, nc))
    return islands


def topological_sort(nodes: Iterable[Hashable], edges: Iterable[tuple[Hashable, Hashable]]) -> list[Hashable]:
    """Kahn's algorithm; edge (a, b) means a before b. Raises ValueError on a cycle. O(V + E)."""
    indegree: dict[Hashable, int] = {n: 0 for n in nodes}
    out: dict[Hashable, list[Hashable]] = defaultdict(list)
    for a, b in edges:
        out[a].append(b)
        indegree.setdefault(a, 0)
        indegree[b] = indegree.get(b, 0) + 1
    queue = deque(n for n, d in indegree.items() if d == 0)
    order: list[Hashable] = []
    while queue:
        n = queue.popleft()
        order.append(n)
        for m in out[n]:
            indegree[m] -= 1
            if indegree[m] == 0:
                queue.append(m)
    if len(order) != len(indegree):
        raise ValueError("graph has a cycle")
    return order


def dijkstra(graph: dict[Hashable, list[tuple[Hashable, float]]], source: Hashable) -> dict[Hashable, float]:
    """Shortest distances from source, non-negative weights. O((V + E) log V)."""
    dist: dict[Hashable, float] = {source: 0.0}
    heap: list[tuple[float, int, Hashable]] = [(0.0, 0, source)]
    counter = 1                                # tie-breaker: nodes need not be comparable
    while heap:
        d, _, node = heapq.heappop(heap)
        if d > dist.get(node, float("inf")):
            continue                           # stale entry
        for nxt, w in graph.get(node, []):
            nd = d + w
            if nd < dist.get(nxt, float("inf")):
                dist[nxt] = nd
                heapq.heappush(heap, (nd, counter, nxt))
                counter += 1
    return dist


class UnionFind:
    """Disjoint sets with path compression + union by size. ~O(1) amortised."""

    def __init__(self) -> None:
        self._parent: dict[Hashable, Hashable] = {}
        self._size: dict[Hashable, int] = {}

    def find(self, x: Hashable) -> Hashable:
        if x not in self._parent:
            self._parent[x], self._size[x] = x, 1
        root = x
        while self._parent[root] != root:
            root = self._parent[root]
        while self._parent[x] != root:         # path compression
            self._parent[x], x = root, self._parent[x]
        return root

    def union(self, a: Hashable, b: Hashable) -> bool:
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return False
        if self._size[ra] < self._size[rb]:
            ra, rb = rb, ra
        self._parent[rb] = ra
        self._size[ra] += self._size[rb]
        return True


# --------------------------------------------------------------------------- #
# Trie
# --------------------------------------------------------------------------- #
class Trie:
    """Prefix tree. insert / contains / starts_with are O(len(word))."""

    _END = "$"

    def __init__(self) -> None:
        self._root: dict = {}

    def insert(self, word: str) -> None:
        node = self._root
        for ch in word:
            node = node.setdefault(ch, {})
        node[self._END] = True

    def contains(self, word: str) -> bool:
        node = self._walk(word)
        return node is not None and self._END in node

    def starts_with(self, prefix: str) -> list[str]:
        """All inserted words with this prefix, sorted."""
        node = self._walk(prefix)
        if node is None:
            return []
        found: list[str] = []
        stack = [(node, prefix)]
        while stack:
            cur, path = stack.pop()
            for ch, child in cur.items():
                if ch == self._END:
                    found.append(path)
                else:
                    stack.append((child, path + ch))
        return sorted(found)

    def _walk(self, prefix: str) -> dict | None:
        node = self._root
        for ch in prefix:
            if ch not in node:
                return None
            node = node[ch]
        return node


# --------------------------------------------------------------------------- #
# Dynamic programming
# --------------------------------------------------------------------------- #
def edit_distance(a: str, b: str) -> int:
    """Levenshtein distance, O(len(a) * len(b)) time, O(len(b)) space."""
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        cur = [i] + [0] * len(b)
        for j, cb in enumerate(b, 1):
            cur[j] = min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (ca != cb))
        prev = cur
    return prev[-1]


def longest_increasing_subsequence(nums: Sequence[int]) -> int:
    """Length of the strictly increasing LIS. O(n log n) patience sorting."""
    tails: list[int] = []
    for x in nums:
        i = bisect_left(tails, x)
        if i == len(tails):
            tails.append(x)
        else:
            tails[i] = x
    return len(tails)


def coin_change(coins: Sequence[int], amount: int) -> int:
    """Fewest coins summing to amount, -1 if impossible. Top-down memo, O(amount * len(coins))."""

    @cache
    def best(rest: int) -> float:
        if rest == 0:
            return 0
        if rest < 0:
            return float("inf")
        return 1 + min((best(rest - c) for c in coins), default=float("inf"))

    result = best(amount)
    best.cache_clear()
    return -1 if result == float("inf") else int(result)


# --------------------------------------------------------------------------- #
# Backtracking
# --------------------------------------------------------------------------- #
def subsets(items: Sequence[Hashable]) -> list[list[Hashable]]:
    """All subsets (power set). O(n * 2^n)."""
    out: list[list[Hashable]] = []
    current: list[Hashable] = []

    def go(i: int) -> None:
        if i == len(items):
            out.append(current.copy())
            return
        go(i + 1)                       # skip items[i]
        current.append(items[i])        # take items[i]
        go(i + 1)
        current.pop()

    go(0)
    return out


# --------------------------------------------------------------------------- #
# Self-tests
# --------------------------------------------------------------------------- #
def _run_tests() -> None:
    assert two_sum([2, 7, 11, 15], 9) == (0, 1)
    assert two_sum([1, 2], 10) is None
    assert sorted(map(sorted, group_anagrams(["eat", "tea", "tan", "ate", "nat", "bat"]))) == [
        ["ate", "eat", "tea"], ["bat"], ["nat", "tan"]]

    assert longest_unique_substring("abcabcbb") == 3
    assert longest_unique_substring("") == 0
    assert longest_unique_substring("abba") == 2
    assert min_window_with_sum([2, 3, 1, 2, 4, 3], 7) == 2
    assert min_window_with_sum([1, 1], 5) == 0

    assert count_subarrays_with_sum([1, 1, 1], 2) == 2
    assert count_subarrays_with_sum([1, -1, 0], 0) == 3

    assert merge_intervals([[1, 3], [2, 6], [8, 10], [15, 18]]) == [[1, 6], [8, 10], [15, 18]]
    assert merge_intervals([[1, 4], [4, 5]]) == [[1, 5]]
    assert merge_intervals([]) == []
    assert min_meeting_rooms([[0, 30], [5, 10], [15, 20]]) == 2
    assert min_meeting_rooms([[1, 2], [2, 3]]) == 1

    assert first_true(0, 100, lambda x: x * x >= 50) == 8
    assert first_true(0, 10, lambda x: False) == 10
    assert search_rotated([4, 5, 6, 7, 0, 1, 2], 0) == 4
    assert search_rotated([4, 5, 6, 7, 0, 1, 2], 3) == -1
    assert search_rotated([], 1) == -1

    assert top_k_frequent([1, 1, 1, 2, 2, 3], 2) == [1, 2]
    assert list(merge_sorted([[1, 4, 7], [2, 5], [], [0, 9]])) == [0, 1, 2, 4, 5, 7, 9]
    rm = RunningMedian()
    for x, expected in [(5, 5.0), (15, 10.0), (1, 5.0), (3, 4.0)]:
        rm.add(x)
        assert rm.median() == expected

    g = {"a": ["b", "c"], "b": ["d"], "c": ["d"], "d": ["e"]}
    assert bfs_shortest_path(g, "a", "e") in (["a", "b", "d", "e"], ["a", "c", "d", "e"])
    assert bfs_shortest_path(g, "e", "a") is None
    assert count_islands([list("11000"), list("11000"), list("00100"), list("00011")]) == 3
    assert count_islands([]) == 0
    order = topological_sort(["a", "b", "c", "d"], [("a", "b"), ("b", "c"), ("a", "d")])
    assert order.index("a") < order.index("b") < order.index("c") and order.index("a") < order.index("d")
    try:
        topological_sort([], [("x", "y"), ("y", "x")])
        raise AssertionError("cycle not detected")
    except ValueError:
        pass
    wg = {"a": [("b", 1), ("c", 4)], "b": [("c", 2), ("d", 6)], "c": [("d", 3)]}
    assert dijkstra(wg, "a") == {"a": 0, "b": 1, "c": 3, "d": 6}

    uf = UnionFind()
    assert uf.union(1, 2) and uf.union(3, 4) and not uf.union(2, 1)
    assert uf.find(1) == uf.find(2) and uf.find(1) != uf.find(3)

    t = Trie()
    for w in ["car", "card", "care", "dog"]:
        t.insert(w)
    assert t.contains("car") and not t.contains("ca")
    assert t.starts_with("car") == ["car", "card", "care"]
    assert t.starts_with("x") == []

    assert edit_distance("kitten", "sitting") == 3
    assert edit_distance("", "abc") == 3
    assert longest_increasing_subsequence([10, 9, 2, 5, 3, 7, 101, 18]) == 4
    assert coin_change([1, 2, 5], 11) == 3
    assert coin_change([2], 3) == -1
    assert coin_change([1], 0) == 0

    assert len(subsets([1, 2, 3])) == 8 and [] in subsets([1, 2, 3])

    print("all pattern tests passed")


if __name__ == "__main__":
    _run_tests()
