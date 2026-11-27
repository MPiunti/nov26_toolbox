---
name: algorithms_skill
description: Catalogue of algorithm and data-structure patterns for coding interviews — how to recognise which pattern a problem needs, target complexities, and tested Python templates (hashing, sliding window, prefix sums, intervals, binary search, heaps, graphs, union-find, trie, DP, backtracking). Read this skill when solving or reviewing an algorithmic problem.
---

# Algorithms Skill

Pattern recognition first, code second. Once the pattern is named, write the solution directly in a notebook cell, adapting the matching template from [`patterns.py`](patterns.py). The templates are standard-library only and self-tested. Use them as reference only: never `%run` or import the file, and never execute cells. The user runs them.

Follow the process in `interview_workflow_skill`; code style in `python_coding_skill`.

## Recognise the pattern

| Signal in the problem | Pattern | Typical target | Template in `patterns.py` |
|---|---|---|---|
| "find pair / complement", "seen before", "group by" | Hash map / set | O(n) | `two_sum`, `group_anagrams` |
| Contiguous subarray/substring with a constraint | Sliding window | O(n) | `longest_unique_substring`, `min_window_with_sum` |
| Subarray sum equals k, with negatives; range sums | Prefix sums + hash map | O(n) | `count_subarrays_with_sum` |
| Sorted input, pair/triple sums, palindromes | Two pointers | O(n) | (inline: `l, r = 0, n-1`) |
| Overlapping ranges, scheduling, calendars | Sort by start + sweep / heap of ends | O(n log n) | `merge_intervals`, `min_meeting_rooms` |
| Sorted data, "minimum x such that…", monotone answer | Binary search (on index or on answer) | O(log n) · cost(pred) | `first_true`, `search_rotated` |
| Top-k, k-th largest, merge k sorted, streaming median | Heap | O(n log k) | `top_k_frequent`, `merge_sorted`, `RunningMedian` |
| Shortest path, unweighted / grid | BFS | O(V + E) | `bfs_shortest_path` |
| Connected regions, flood fill | DFS (iterative) / union-find | O(V + E) | `count_islands`, `UnionFind` |
| Dependencies, build order, course schedule | Topological sort (Kahn) | O(V + E) | `topological_sort` |
| Weighted shortest path, non-negative weights | Dijkstra | O((V+E) log V) | `dijkstra` |
| Dynamic connectivity, "are a and b connected", merging groups | Union-find | ~O(α(n)) per op | `UnionFind` |
| Prefix lookup, autocomplete, word dictionary | Trie | O(len(word)) | `Trie` |
| "Number of ways", "min/max cost", overlapping subproblems | DP (memo first, then tabulate) | depends | `edit_distance`, `coin_change`, `longest_increasing_subsequence` |
| "All combinations / permutations / subsets" | Backtracking | exponential | `subsets` |
| Next greater element, histogram, monotone constraint | Monotonic stack | O(n) | (inline: stack of indices) |

## Complexity sanity check from input size

| n up to | Feasible complexity |
|---|---|
| ~20 | O(2^n), O(n!) for ~10 |
| ~500 | O(n^3) |
| ~5,000 | O(n^2) |
| ~10^6 | O(n log n), O(n) |
| ~10^9+ | O(log n), O(1), or math |

## Pitfalls to check before declaring done

* **Off-by-one**: are intervals closed `[a, b]` or half-open `[a, b)`? Say it explicitly.
* **Empty input** and single-element input handled.
* **Recursion depth**: Python's default limit is ~1000 — use an explicit stack for DFS on large inputs.
* **Mutable defaults** (`def f(x, acc=[])`) — never.
* **Heap tuples**: add a tie-breaker counter when the payload is not comparable.
* **Integer overflow** is not an issue in Python, but mention it if the interviewer asks about Java/Scala/C++.
* **Stale heap entries** in Dijkstra/lazy deletion — skip when popped distance > best known.
* **Mutating input** — copy if the caller might reuse it; state it as an assumption.

## Scaling an algorithm (architect follow-up)

When asked "what if the data doesn't fit in memory / is distributed?":

* **Sort / merge** → external sort: sort chunks, k-way merge (`merge_sorted`) — the same idea as Spark's sort-based shuffle.
* **Counting / top-k** → map-side partial aggregation then reduce (Spark `groupBy().agg()`); approximate with Count-Min Sketch / HyperLogLog (`approx_count_distinct`).
* **Joins** → hash partition both sides on the key (shuffle hash join) or broadcast the small side.
* **Graphs** → iterative BFS/label propagation per superstep (Pregel / GraphFrames).
* **Streams** → bounded state: windows, watermarks, heaps of size k.
