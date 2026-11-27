---
name: python_coding_skill
description: General Python coding conventions for clean, typed, testable code — naming, data modelling with dataclasses, error handling, standard-library idioms, and lightweight notebook testing (only when asked). Read this skill when writing or reviewing any plain-Python code (non-Spark), including interview solutions.
---

# Python Coding Skill

General-purpose Python conventions. For PySpark specifics see `coding_skill`; for SQL / schema work see `database_skill`; for the interview process see `interview_workflow_skill`.

## Style

* Python 3.10+, PEP 8, `snake_case` functions/variables, `PascalCase` classes, `UPPER_CASE` constants.
* Type hints on every public signature; use `from __future__ import annotations` at the top.
* Names describe domain meaning (`expires_at`, `pending_writes`), not types (`dict1`, `lst`).
* Functions do one thing and fit on a screen. Early `return` over nested `if`s.
* Docstring on every public function/class: one line on what it does, one on assumptions or return shape when not obvious.
* Comments explain *why* (invariants, trade-offs), never *what*.

## Data modelling

* Use `@dataclass(frozen=True, slots=True)` for value objects; `@dataclass` with explicit fields for mutable state.
* Use `enum.Enum` for closed sets of states instead of string literals.
* Keep the data model separate from algorithms and from I/O.
* Prefer composition over inheritance; use `typing.Protocol` to describe interfaces when there are multiple implementations.

## Standard-library toolbox (reach for these first)

| Need | Use |
|---|---|
| Counting / grouping | `collections.Counter`, `collections.defaultdict(list)` |
| FIFO queue / BFS | `collections.deque` (`append`, `popleft`) |
| Ordered dict with move-to-end (LRU) | `collections.OrderedDict` |
| Priority queue / top-k | `heapq` (min-heap; push `(-score, item)` for max-heap) |
| Sorted insert / range search | `bisect.bisect_left`, `bisect.insort` |
| Memoisation | `functools.cache` / `lru_cache` |
| Combinatorics / chaining | `itertools` (`accumulate`, `groupby`, `pairwise`, `product`, `chain`) |
| Thread safety | `threading.Lock`, `RLock`, `Condition` |
| Time in tests | inject a clock function instead of calling `time.time()` directly |

## Error handling

* Validate inputs once at the public API boundary; raise specific built-ins (`ValueError`, `KeyError`, `TypeError`) or a small custom exception hierarchy.
* Never swallow exceptions with a bare `except:`; catch the narrowest type and add context.
* Do not use exceptions for normal control flow in hot loops.

## Testing (only when the user asks)

Default is the agile loop: write the cell, the user runs it, fix errors and redo. Write tests only on explicit request, using plain `assert`s or `unittest` in a notebook cell:

```python
# Quick: plain asserts in the same cell
assert merge_intervals([[1, 3], [2, 6]]) == [[1, 6]]
assert merge_intervals([]) == []

# Structured: unittest inside a notebook cell
import unittest

class TestMerge(unittest.TestCase):
    def test_overlap(self):
        self.assertEqual(merge_intervals([[1, 3], [2, 6]]), [[1, 6]])

    def test_empty(self):
        self.assertEqual(merge_intervals([]), [])

unittest.main(argv=["ignored"], exit=False, verbosity=2)
```

Test checklist: happy path, empty input, single element, duplicates, boundaries (0, max, negative), invalid input raises, and — for stateful classes — sequences of operations, not just single calls.

## Determinism

* Inject time (`clock: Callable[[], float] = time.monotonic`) and randomness (`rng: random.Random`) so behaviour is testable.
* Never depend on dict/set iteration order for correctness unless it's insertion order you control.

## Review checklist

* [ ] Typed signatures and docstrings on public API.
* [ ] Assumptions written down; inputs validated at the boundary.
* [ ] Complexity stated for non-trivial functions.
* [ ] Code runs top-to-bottom in a notebook cell (tests only if requested).
* [ ] No global mutable state, no `print` debugging left in library code (use `logging`).
