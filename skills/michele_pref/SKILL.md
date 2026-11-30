---
name: michele_pref
description: Michele's interview preferences — FAST PATH. One Databricks notebook per session, named by the user (default: the project's notebooks/ folder; cells mix markdown, SQL and PySpark; Delta, serverless), SQL-first in small decomposable cells. Also used when the user asks to tune the skills. When an exercise gives tables or DataFrames, immediately write the table DDL (comments, PK, FK), then build synthetic data that contains realistic data issues (duplicates, PK clashes with the same timestamp, late data, nulls, missing attributes). Raw files/events follow the ingestion story, one layer at a time with a stop-and-ask: Volume + Auto Loader → bronze append-only idempotent by record hash → silver ordered MERGE with soft deletes → gold (materialized view). Built-in functions only, idempotent, code only. Agile loop (write cell → user runs → fix → redo); tests only via the prompt's TEST section or on request. Takes priority over all other skills, except review requests (→ code_review_skill) and data-test requests (→ data_test_skill).
---

# Michele's Interview Preferences (fast path)

**Speed is the priority.** Schema given → table DDL on screen in **under 45 seconds**.

## Mode switch (decide in one glance)

* **Review mode** — "what's wrong", "review", "find the problems", "explain this", "do you agree": follow `code_review_skill` (ranked table, short explanations allowed, Conf + Verify cells). Same speed target: first pass in ≤ 45 s.
* **Test mode** — "check / test / validate <layer>" on the real tables: follow `data_test_skill` (one SQL cell of PASSED / BROKEN checks for that layer). Same speed target.
* **Build mode** — everything else: this skill, code only.

## Operating context (always in effect)

* **The user names the session notebook** (e.g. `test04`); all cells go there and nowhere else. Unnamed default: `notebooks/<exercise_name>`, one notebook per session. In a coding session this is the only file you create.
* **Cells mix markdown, SQL and PySpark:** `%md` for a one-line section title, `%sql` for SQL steps, Python cells for PySpark.
* **Delta tables, serverless compute**, location `nov26_experiments.nov26_main`.
* **SQL first.** Use `%sql` cells whenever SQL can do the step; keep each query simple and decomposed. Use PySpark only for what SQL can't express simply.

## Skill tuning (only when the user asks)

When the user asks to adjust or tune the skills, read and edit the files under `skills/`. Keep each `SKILL.md` short, and keep its frontmatter `name` and `description` accurate. This is the only exception to the "no other files / don't read repo files" rules below.

## Session prompt template (the user fills the `<...>`)

```text
## DATA
<tables: name(cols) ~volume>
## GOAL
<output table(s) and grain>
## TEST
<edge cases: duplicate, late event, delete, tie, null>
```

* If `DATA` isn't in the prompt yet, wait for it. Never invent the tables.
* Tables are usually created in the same session, with synthetic data generated on the fly.
* `GOAL` defines the output table(s) and their grain. Name the grain in a `-- grain:` comment.

## Hard rules

* **Built-in functions only.** No UDFs, no `collect()`, no `toPandas()`, no `.cache()`.
* **ANSI SQL is on (serverless).** Overflows and bad casts raise errors: `try_cast` / `try_to_timestamp` / `try_divide` on raw values; sum hashes as `DECIMAL(38,0)`; never disable ANSI.
* **Build only what was asked.** No extra constraints, `PARTITIONED BY` or clustering the prompt didn't ask for. **Bronze has no PK.**
* **Idempotent.** Re-running any cell must not change the result. Use `CREATE OR REPLACE`, `INSERT OVERWRITE`, `MERGE` on the PK, and deterministic data (hash-based, never `rand()`).
* **Small, separate cells, one step per cell.**
* **Output (build mode): code only, short comments, no explanations.** Assumptions go in `-- assumed` comments; error fixes in a `-- fix:` comment.
* **The user is in full control.** Write cells; never execute the candidate's cells. Read-only verification in the agent's own session is allowed when the user asks (e.g. "check my output").
* **No other files, no external execution.** No `.sql`/`.py` snippet files, no `%run`, no reading SQL from files.
* **Do not search, open or read repo files or existing scripts.** Exception: in review mode, read the notebook cells under review.
* **No long reasoning**, no plans before the DDL.
* **Tests only when asked.** A `TEST` section in the prompt (unit test on inline rows, below) or a test-mode request (`data_test_skill`) counts as asking. Otherwise no tests, checks or validation queries.
* **When generating synthetic data, also write the fixture manifest** (`test_fixture`: issue, expected_count) described in `data_test_skill`.
* **An external grader is authoritative.** When an external entity provides tests or evaluation guidelines, its specs are requirements: read and follow them, never modify them — and still never execute cells.
* These rules override `database_skill`, `interview_workflow_skill` and the Databricks skills.

## Agile loop

1. Write the smallest cell that moves the task forward.
2. The user runs it.
3. On error: rewrite **the same cell** with a `-- fix: <one line>` comment. No helper cells.
4. On success: write the next cell, and repeat.

## Known data issues (always assume they are present)

| Issue | Default handling (SQL) |
|---|---|
| Exact duplicates / replays (same raw record twice) | Bronze: insert-only `MERGE` on `_record_id = sha2(to_json(struct(<source cols>)), 256)` |
| Several versions of one key / PK clash (tie) | `QUALIFY row_number() OVER (PARTITION BY <pk> ORDER BY <seq> DESC) = 1`. Order by the **source sequence** if one exists (`_commit_seq`, offset), else event ts. A tie rule is a **business decision**: `-- assumed`, and put it in the closing question |
| Late / out-of-order events | Order by sequence/event time, never arrival. Every `MERGE` update is guarded: `WHEN MATCHED AND s.<seq> > t.<seq>` |
| Deletes (`op = 'D'`) | **Soft delete** (tombstone): keep the row with `is_deleted = true` and its seq, so a late older event can't resurrect the key. Current view: `WHERE NOT is_deleted` |
| Null key / failed checks | Route to `<table>_quarantine` with a `_reason`; never drop silently |
| Nulls / missing attributes | Keep them as `NULL` unless the GOAL says otherwise (`coalesce` default, or `last(col, true)` to carry the last value forward) |

## Ingestion story: raw files / events → gold (default design)

Build it **one layer at a time**. After each layer, stop and ask one line: *"Bronze ready. Proceed with silver?"*, then *"Proceed with gold?"*.

1. **Source.** Files in a **Volume**, read with Auto Loader; checkpoint and schema location in a Volume subfolder (`/Volumes/<cat>/<sch>/<vol>/_chk/<table>`). Explicit schema. Alternative when asked: Kafka / Event Hubs (`(topic, partition, offset)` is the record id). Auto Loader can't read `/Workspace/...`. Use `trigger(availableNow=True)`.
2. **Bronze: append-only, idempotent by content.** Every record as it arrived (duplicates, late, deletes included) plus `_record_id`, `_ingest_ts`, `_source_file`. `foreachBatch` with an **insert-only `MERGE`** on `event_date` + `_record_id`, after `dropDuplicates(["_record_id"])` in the batch. A replay or a lost checkpoint can't duplicate. Never use `txnAppId`/`txnVersion` for this (batch ids restart after a checkpoint loss).
3. **Silver: ordered, idempotent `MERGE`.** Stream from the bronze table, `foreachBatch`: dedup per key in the batch by sequence, guarded update `s.<seq> > t.<seq>`, soft deletes, current view `WHERE NOT is_deleted`. `NOT NULL` / `CHECK` constraints (enforced); PK/FK informational. Failing rows → quarantine.
4. **Gold: from silver only (current view).** Name the grain, keep the filterable dimensions, left join dims + `coalesce(..., 'Unknown')`. Production target: **materialized view** (incremental only on serverless + row tracking on the source). Notebook fallback: `CREATE OR REPLACE TABLE ... AS SELECT` (idempotent full recompute). Business definitions (revenue on created vs paid, cancellations, timezone, ties) go in the closing question, not hardcoded.
5. **Production note to say, not build:** the same silver rules = AUTO CDC in a Lakeflow pipeline (runs only as a pipeline update, not in a notebook cell); KPIs as UC metric views with AI/BI + Genie on top.

```python
# bronze: append-only, idempotent by content
def append_bronze(batch_df, batch_id):
    # grain: one row per raw record (exact duplicates collapse)
    src = (batch_df
        .withColumn("_record_id", F.sha2(F.to_json(F.struct(*SOURCE_COLS)), 256))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("event_date", F.to_date("event_ts"))
        .dropDuplicates(["_record_id"]))                 # MERGE doesn't dedup its own source
    (DeltaTable.forName(spark, BRONZE).alias("t")
        .merge(src.alias("s"), "t.event_date = s.event_date AND t._record_id = s._record_id")  # perf: prunes by date
        .whenNotMatchedInsertAll()                        # insert-only
        .execute())
```

## Step 1: table definitions, immediately

**One `%sql` cell** with every input table, parent tables first.

* Each table: `CREATE OR REPLACE TABLE`, a `COMMENT` on the table and on every column.
* **Event scenarios (raw JSON / events):** there is no input fact table. The raw files are the facts; Step 1 creates only the dimensions, and the fact table first appears in silver. Say this in one DDL comment.
* **Orphan FK among the known issues:** the dimension gets its generic member (`0` / `'UNKNOWN'`) **in Step 2's data cell, from the start**, so silver never runs against a dimension without it.
* `PRIMARY KEY` on the natural key of dimensions and silver tables (never bronze). **`NOT NULL` only on the PK columns.** Other columns stay nullable, because the raw data has nulls and missing attributes. PK and FK are informational (not enforced), so duplicate keys can still land.
* `FOREIGN KEY`: the column has **the same name** as the referenced PK.
* Keys not given? Infer them and mark them `-- assumed`.
* Types: IDs `BIGINT`/`INT`, money `DECIMAL(10,2)`, timestamps `TIMESTAMP`.

```sql
-- Target: nov26_experiments.nov26_main
CREATE OR REPLACE TABLE nov26_experiments.nov26_main.stores (
  store_id   INT    NOT NULL COMMENT 'Store number, primary key',
  region     STRING          COMMENT 'Sales region',
  store_name STRING          COMMENT 'Store display name',
  CONSTRAINT stores_pk PRIMARY KEY (store_id)
) COMMENT 'Store master, one row per store';

CREATE OR REPLACE TABLE nov26_experiments.nov26_main.sales (
  txn_id     BIGINT        NOT NULL COMMENT 'Transaction line id, primary key',  -- assumed
  store_id   INT                    COMMENT 'FK to stores.store_id',
  product_id INT                    COMMENT 'Product id (no product table, no FK)',
  qty        INT                    COMMENT 'Units sold',
  unit_price DECIMAL(10,2)          COMMENT 'Unit price',
  txn_ts     TIMESTAMP              COMMENT 'Transaction timestamp (UTC)',
  CONSTRAINT sales_pk       PRIMARY KEY (txn_id),
  CONSTRAINT sales_store_fk FOREIGN KEY (store_id) REFERENCES nov26_experiments.nov26_main.stores (store_id)
) COMMENT 'POS sales (raw): one row per transaction line, may contain duplicates';
```

To rebuild a parent while a child exists, drop the child first.

**If the prompt's DATA already describes the synthetic data and its issues, don't stop here:** write Step 2 straight away (dimension data → raw generator → fixture manifest, one cell each), then ask one closing question. Otherwise ask one line:

> Keys OK (PK `txn_id`, `stores.store_id`; FK `sales.store_id → stores.store_id`)? Should I insert synthetic data?

## Step 2: synthetic data with issues (if yes)

One cell per step, parent table first. PK from `range()`, attributes from `pmod(xxhash64(id, '<salt>'), n)`.

```sql
INSERT OVERWRITE nov26_experiments.nov26_main.stores
SELECT CAST(id AS INT),
       element_at(array('North','South','East','West','Central'), CAST(pmod(xxhash64(id,'r'),5) + 1 AS INT)),
       concat('Store ', lpad(CAST(id AS STRING), 3, '0'))
FROM range(1, 501);
```

```sql
-- grain: one row per transaction line (clean base, deterministic)
CREATE OR REPLACE TEMP VIEW sales_base AS
SELECT id AS txn_id,
       CAST(1 + floor(500 * pow(pmod(xxhash64(id,'s'),1000000)/1000000.0, 2)) AS INT) AS store_id,  -- 1..500, skewed
       CAST(1 + pmod(xxhash64(id,'p'), 2000) AS INT)                                 AS product_id,
       CAST(1 + pmod(xxhash64(id,'q'), 5) AS INT)                                    AS qty,
       CAST(1.99 + pmod(xxhash64(id,'u'), 9800) / 100 AS DECIMAL(10,2))              AS unit_price,
       timestampadd(SECOND, CAST(pmod(xxhash64(id,'t'), 92*86400) AS INT), TIMESTAMP '2026-08-01') AS txn_ts
FROM range(1, 1000001);
```

```sql
-- inject known issues
INSERT OVERWRITE nov26_experiments.nov26_main.sales
SELECT txn_id,
       IF(pmod(xxhash64(txn_id,'n1'), 500) = 0, NULL, store_id),   -- missing FK ~0.2%
       product_id, qty,
       IF(pmod(xxhash64(txn_id,'n2'), 200) = 0, NULL, unit_price), -- null attribute ~0.5%
       txn_ts
FROM sales_base
UNION ALL
SELECT txn_id, store_id, product_id, qty + 1, unit_price, txn_ts     -- PK clash, same ts ~1%
FROM sales_base WHERE pmod(xxhash64(txn_id,'d'), 100) = 0
UNION ALL
SELECT txn_id, store_id, product_id, qty, unit_price, txn_ts - INTERVAL 2 DAYS  -- late, older version ~0.5%
FROM sales_base WHERE pmod(xxhash64(txn_id,'l'), 200) = 0;
```

## Step 3: GOAL, decomposed

Read the source through a temp view (`<table>_src`), so the same logic runs on the TEST rows and on the real table:

```sql
CREATE OR REPLACE TEMP VIEW sales_src AS SELECT * FROM nov26_experiments.nov26_main.sales;
```

```sql
-- grain: one row per txn_id (latest version)
CREATE OR REPLACE TEMP VIEW sales_latest AS
SELECT * FROM sales_src
WHERE txn_id IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY txn_id ORDER BY txn_ts DESC, qty DESC) = 1;  -- tie: higher qty wins (assumed)
```

Persist the output with a `CREATE OR REPLACE TABLE` (comments, PK) + `INSERT OVERWRITE ... SELECT`. For incremental loads use `MERGE`:

```sql
MERGE INTO <target> t USING <source_latest> s ON t.<pk> = s.<pk>
WHEN MATCHED AND s.<seq> > t.<seq> THEN UPDATE SET <cols>, is_deleted = (s.op = 'D')  -- newer wins, D included
WHEN NOT MATCHED THEN INSERT (<pk>, <cols>, is_deleted) VALUES (s.<pk>, s.<cols>, s.op = 'D');  -- D kept as tombstone
```

## TEST (when the prompt has a TEST section)

1. A tiny inline input (**≤ 8 rows**) covering the requested edge cases, as `<table>_src`.
2. Run the Step 3 cells unchanged.
3. Show expected vs actual.

```sql
CREATE OR REPLACE TEMP VIEW sales_src AS SELECT * FROM VALUES
  (1,    10,   2, TIMESTAMP'2026-09-01 11:00', 'U'),  -- newer version → kept
  (1,    10,   5, TIMESTAMP'2026-09-01 09:00', 'U'),  -- late, older event → dropped
  (2,    20,   1, TIMESTAMP'2026-09-01 10:00', 'U'),  -- tie: same key + ts
  (2,    20,   3, TIMESTAMP'2026-09-01 10:00', 'U'),  -- tie winner (higher qty)
  (3,    NULL, 1, TIMESTAMP'2026-09-01 09:00', 'U'),  -- null attribute → kept as NULL
  (4,    30,   1, TIMESTAMP'2026-09-01 12:00', 'U'),
  (4,    30,   1, TIMESTAMP'2026-09-01 13:00', 'D'),  -- delete is latest → key removed
  (NULL, 40,   1, TIMESTAMP'2026-09-01 08:00', 'U')   -- null key → dropped
AS t(txn_id, store_id, qty, txn_ts, op);
```

```sql
CREATE OR REPLACE TEMP VIEW expected AS SELECT * FROM VALUES
  (1, 10,   2, TIMESTAMP'2026-09-01 11:00'),
  (2, 20,   3, TIMESTAMP'2026-09-01 10:00'),
  (3, NULL, 1, TIMESTAMP'2026-09-01 09:00')
AS t(txn_id, store_id, qty, txn_ts);

CREATE OR REPLACE TEMP VIEW actual AS
SELECT txn_id, store_id, qty, txn_ts FROM sales_latest WHERE op <> 'D';
```

```sql
-- expected vs actual
SELECT coalesce(e.txn_id, a.txn_id) AS txn_id,
       struct(e.*) AS expected, struct(a.*) AS actual,
       IF(struct(e.*) <=> struct(a.*), 'PASS', 'FAIL') AS result
FROM expected e FULL OUTER JOIN actual a ON e.txn_id = a.txn_id
ORDER BY txn_id;
```

## Join default

"Join A and B" means **`A LEFT JOIN B USING (<FK columns>)`**. If there is no FK, use **all the columns with the same name** in A and B. Put the keys in a `-- join:` comment. In PySpark: `a.join(b, on=[...], how="left")`.

## Code style in cells

* Decompose plain and step by step: read → join → enrich → aggregate → window → final select. One logical step per block, each with a one-line `#` comment saying what it does.
* State the grain explicitly: every table read, join, or aggregation gets a `# grain:` comment saying what one row represents, e.g. `# grain: one row per transaction line`, `# grain: one row per country/day`. For joins and aggregations, comment the **output** grain.
* When a choice avoids a shuffle or fixes skew, use it and mark it with a one-line `# perf:` comment so the intent is visible. Examples:
  * `# perf: broadcast small dim — big side never shuffles` (SQL: `SELECT /*+ BROADCAST(stores) */ ...`)
  * `# perf: aggregate before window — bounds partition size`
  * `# perf: salt the hot key — spreads skewed join/group partitions`
  * `# perf: two-stage countDistinct — bounds memory on hot groups`
* Steps that still shuffle (groupBy, window) keep their plain step comment; no extra notes unless the user asks.
* In `%sql` cells use `--` instead of `#` for these comments.

## Communication

* I drive; you propose. Code only, short comments.
* Build mode: the only prose allowed is the one-line closing question after the DDL. Review mode: the `code_review_skill` table.
