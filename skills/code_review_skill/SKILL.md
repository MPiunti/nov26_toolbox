---
name: code_review_skill
description: FAST review of existing code (PySpark, SQL, Delta, streaming) and of other agents' answers — "what's wrong", "review cell N", "find the problems", "do you agree". Ranked table by business impact with confidence, proving cells and explain() reading. Takes priority over michele_pref for review requests.
---

# Code Review Skill (fast)

The interview scores **reading and critiquing code**, not writing it. First pass on screen in **≤ 45 seconds**.

## First pass (always this shape)

One table, ranked by impact, max 10 rows:

| # | Line | Problem | Impact | Fix | Conf |
|---|---|---|---|---|---|

* **Line:** the exact code, quoted short (or cell/line ref).
* **Problem:** name the operator, column or value. No "always" / "never".
* **Impact:** what the customer sees: wrong numbers, cost, failure, latency.
* **Fix:** one line, Databricks-native when one exists (Auto Loader, AUTO CDC, materialized view, expectations, AQE).
* **Conf:** High / Med / Low.

Then, only if needed:

* **Verify:** one cell per Med/Low claim (≤ 8-row test or `explain`). Write it; the user runs it.
* **Ask:** business decisions to confirm (tie rule, revenue definition, timezone).

No other prose. Details only on request. Don't rewrite the code unless asked.

## Ranking

1. **Wrong numbers:** double counts, dropped rows, wrong units, wrong ordering, deletes.
2. **Cost / slower over time:** full re-reads, unbounded state, no pruning, UDFs, driver collects.
3. **Robustness / ops:** schema inference, checkpoints, idempotency.
4. Style.

## Rules

* **Read the line before claiming.** Never report what the code already does (e.g. a key already in the `MERGE` condition).
* **Unsure about platform behaviour → Conf Low + a Verify cell.** Never assert it.
* **The brief's symptoms are clues:** "numbers don't match" → correctness; "slower every day" → growing state or re-reads.
* **Reviewing another agent:** three short lists — Agree / Correct / Missed — then the top 3 by impact.

## Trap checklist (scan top to bottom)

* **Reads:** full folder re-read (no Auto Loader/checkpoint); schema inferred on raw JSON; report reading bronze (duplicates).
* **Dedup & ordering:** `dropDuplicates(key)` keeps an arbitrary row; ordering by business ts when a source sequence exists; ties resolved silently (business decision); exact vs conflicting duplicates.
* **CDC:** deletes applied as updates or inserted; late event overwrites newer (no `s.seq > t.seq` guard); `updateAll` copies technical columns (`op`, seq).
* **Events:** status lifecycle summed (CREATED + PAID counted twice); cancelled not removed; `count` vs distinct.
* **Joins:** inner join silently drops orphans; left join without `coalesce` → NULL bucket; inconsistent join types; late-arriving dimension never re-attributed; stream-static with Delta re-reads the static side each micro-batch.
* **Aggregation & windows:** `Window` without `partitionBy` → global rank; `row_number` vs `rank` on ties; units (pct 0–100 vs 0–1).
* **Filters:** filter on a derived expression (`to_date(ts)`) instead of the partition column; hardcoded dates; UTC vs local business day.
* **Perf:** Python UDF (serialization, no Photon, crashes on null); `collect` / `toPandas` / `count()` re-running the lineage; hot-key skew; missing broadcast.
* **Streaming:** `outputMode("complete")` → unbounded state and full rewrite; no watermark with late data; no trigger (always-on cost); checkpoint in `/tmp` or DBFS root.
* **Output:** CSV through the driver to `/dbfs/tmp` → gold table, UC Volume, or AI/BI dashboard.
* **Constraints:** PK/FK are informational only → expectations or `CHECK`.

## Explain strategy (prove perf claims, don't decorate)

`df.explain("formatted")` or `EXPLAIN FORMATTED <query>`; read bottom-up.

| In the plan | Means |
|---|---|
| `Exchange hashpartitioning(...)` | a shuffle — count them (groupBy, join, window) |
| `BroadcastHashJoin` vs `SortMergeJoin` | small dim broadcast or not |
| `PartitionFilters: []` on a partitioned table | no pruning → full scan |
| `PushedFilters: [...]` | filters pushed down to the scan |
| `BatchEvalPython` / `ArrowEvalPython` | Python UDF in the plan |
| `Exchange SinglePartition` before `Window` | window without `partitionBy` → one task gets everything |
| `AdaptiveSparkPlan isFinalPlan=false` | AQE on; the final plan is known only after a run |

`explain` shows the **plan, not runtime metrics**. Skew and spill (memory overflow to disk) appear only after a run:

* **Query Profile** (serverless / Free Edition) or Spark UI: task duration max ≫ median, spill (disk) > 0, rows per task.
* **Skew check in code:** `df.groupBy(key).count().orderBy(F.desc("count")).limit(10)`.
* **Streaming state drift:** `query.lastProgress["stateOperators"]` — `numRowsTotal` growing every batch = unbounded state.
