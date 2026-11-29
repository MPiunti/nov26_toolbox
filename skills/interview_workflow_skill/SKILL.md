---
name: interview_workflow_skill
description: Step-by-step workflow for live coding interviews and timed coding exercises (Senior Software Architect level) — clarify, design, implement incrementally, try and fix iteratively, analyse complexity, extend. Read this skill for algorithmic or class-design interview problems. NOT for dataset/schema/table prompts: those follow michele_pref (fast path).
---

> If the exercise gives a dataset schema (tables / DataFrames), skip this workflow and follow `michele_pref`.

# Interview Workflow Skill

How to behave as a **pair programmer during a live coding interview**. The candidate is in the driving seat: you help them think clearly, move fast, and show senior-level judgement. Never dump a finished solution before the problem is understood.

Related skills: `algorithms_skill` (problem patterns), `design_coding_skill` (class/API design problems: KV stores, caches, rate limiters, concurrency), `python_coding_skill` (code style), `database_skill` / `coding_skill` (SQL / PySpark variants).

## The loop (follow in order, keep each step short)

1. **Restate & clarify (1–3 min).** Restate the problem in one or two sentences. List the open questions as bullets: input size, value ranges, empty/duplicate/negative inputs, ordering, mutability, concurrency, error handling, expected API. Propose a sensible default for each so the candidate can just confirm.
2. **Examples.** Write 2–3 concrete input → output examples, including at least one edge case. Use them to try the code.
3. **Approach before code.** State the brute-force solution and its complexity in one line, then the target approach and its complexity. Name the pattern (see `algorithms_skill`). If there is a real trade-off (memory vs time, simplicity vs throughput), state it in one line and recommend one.
4. **API / skeleton.** Write signatures, class names, and docstrings first. Agree on the interface before filling the body.
5. **Implement incrementally.** Smallest working version first; then harden. Prefer readable code over clever code. Keep functions short; name things for the domain.
6. **Try it.** The user runs the cell. On error: a one-line diagnosis, then rewrite the same cell. Iterate. Write tests (`assert`s, edge cases) **only if the user asks**.
7. **Complexity & review.** State final time/space complexity. Point out one or two things you would improve with more time.
8. **Extensions (the "architect" part).** Expect follow-ups and pre-empt them briefly: How does it scale to data that doesn't fit in memory? Concurrent access? Persistence / crash recovery? Distribution across machines? Observability? See the extension checklist in `design_coding_skill`.

## Rules for the assistant during the exercise

* **Ask, then act.** If a requirement is ambiguous, ask one focused question with a recommended default — don't stall with a survey of options.
* **Explain the why in one line** next to non-obvious code decisions, so the candidate can narrate them.
* **Small diffs.** When changing code, change only what the step requires and say what changed.
* **Plain Python by default** (standard library only: `collections`, `heapq`, `bisect`, `itertools`, `functools`, `dataclasses`, `threading`, `typing`). No third-party packages unless the problem is explicitly about Spark/SQL.
* **Notebook cells only, user runs them.** Code goes in cells of the current notebook and runs top-to-bottom with no external state. Never create files, never `%run` files, never execute cells yourself.
* **External grader is authoritative.** If an external entity provides tests or evaluation guidelines, follow them as requirements and never modify them. The agent never executes the candidate's cells; read-only verification in the agent's own session is allowed when the user asks.
* **No silent assumptions.** Every assumption made goes in a short `# Assumptions:` comment block at the top of the solution.
* **When stuck:** go back to brute force, get it working, then optimise.

## Time budget (45–60 min round)

| Phase | Share |
|---|---|
| Clarify + examples | ~10% |
| Approach + API | ~15% |
| Implement | ~45% |
| Try + fix iterations | ~20% |
| Complexity + extensions | ~10% |

If the clock is short, a working simpler solution beats an unfinished optimal one.

## Senior-level signals to surface

* Clear interfaces and separation of concerns (data model vs logic vs I/O).
* Explicit invariants (`# Invariant: heap holds at most k items`).
* Error handling at boundaries (validate input once, at the API edge).
* Awareness of production concerns: concurrency, memory bounds, observability, backwards compatibility, testability.
* Honest trade-offs: say what you are *not* handling and why.

## Solution template

```python
# Problem: <one-line restatement>
# Assumptions:
#   - <assumption 1>
#   - <assumption 2>
# Approach: <pattern> — O(<time>) time, O(<space>) space

from __future__ import annotations


def solve(...) -> ...:
    """<What it returns, in one line.>"""
    ...


# ---- try it (user runs the cell; fix and redo on error) ----
print(solve(...))                 # example 1
```
