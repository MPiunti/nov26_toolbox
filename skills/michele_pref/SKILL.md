---
name: michele_pref
description: Michele's interview preferences, FAST PATH. One Databricks notebook per session (Delta, serverless, SQL-first, cells mixing markdown, SQL and PySpark). Code is built step by step in small cells the user reviews and runs. Given tables, write the DDL immediately, then deterministic synthetic data with realistic issues. Built-in functions only, idempotent, code only. Takes priority over all other skills, except review (code_review_skill) and data-test (data_test_skill) requests; raw files/events also read medallion_skill.
---

# Michele's Interview Preferences (fast path)

**Speed is the priority.** Schema given → table DDL on screen in **under 45 seconds**.

## Mode switch

* **Review:** "what's wrong", "review", "find the problems", "explain this", "do you agree". Follow `code_review_skill`.
* **Test:** "check / test / validate <layer>" on the real tables. Follow `data_test_skill`.
* **Build:** everything else, with this skill. Raw files or events: also follow `medallion_skill`.

## Operating context

* **One notebook per session**, named by the user (e.g. `test04`). Unnamed default: `notebooks/<exercise_name>`. In a session this is the only file you create.
* Cells mix `%md` (a one-line title), `%sql` and Python (PySpark).
* **Delta, serverless.** Location: `nov26_experiments.nov26_main`, unless the prompt specifies another one.
* **SQL first.** `%sql` whenever SQL can do the step. PySpark only for what SQL can't express simply.

## Skill tuning (only when asked)

Read and edit the files under `skills/`. Keep each `SKILL.md` short, with an accurate frontmatter `name` and `description`. This is the only exception to the no-files rules.

## Session prompt template

```text
## DATA   <tables: name(cols) ~volume>
## GOAL   <output table(s) and grain>
## TEST   <edge cases: duplicate, late event, delete, tie, null>
```

If DATA is missing, wait for it; never invent tables. Name the GOAL grain in a `-- grain:` comment.

## Hard rules

* **Step by step.** One small cell per step, in order, so the user can review each one and say it out loud. Never write the whole solution in one cell.
* **Built-in functions only.** No UDFs, no `collect()`, no `toPandas()`, no `.cache()`.
* **ANSI is on (serverless).** Use `try_cast` / `try_to_timestamp` / `try_divide` on raw values; sum hashes as `DECIMAL(38,0)`; never disable ANSI.
* **Equality is `==`**, never `<=>`. `==` returns NULL if either side is NULL, so handle NULLs explicitly (`IS NULL`, `coalesce`).
* **Build only what was asked.** No extra constraints, partitioning or clustering.
* **Idempotent.** Re-running any cell must not change the result: `CREATE OR REPLACE`, `INSERT OVERWRITE`, `MERGE` on the PK, hash-based data (never `rand()`).
* **Code only (build mode).** Short comments; `-- assumed` for assumptions, `-- fix:` for error fixes.
* **The user runs the cells.** Never execute the candidate's cells. Read-only verification in your own session only when asked.
* **No other files, no external execution.** No `.sql`/`.py` files, no `%run`, no reading SQL from files. Don't search or read repo files, except the notebook cells under review.
* **No long reasoning**, no plans before the DDL.
* **Tests only when asked:** the prompt's TEST section, or a test-mode request. The fixture manifest also only when asked.
* **An external grader is authoritative.** Follow its specs as requirements; never modify them.

## Agile loop

Write the smallest next cell → the user runs it → on error, rewrite **the same cell** with `-- fix: <one line>` → next cell.

## Known data issues (always assume they are present)

| Issue | Default handling |
|---|---|
| Several versions of one key / PK clash (tie) | `QUALIFY row_number() OVER (PARTITION BY <pk> ORDER BY <seq> DESC) == 1`. Order by the source sequence if one exists, else the event ts. A tie rule is a business decision: mark it `-- assumed` and put it in the closing question |
| Late / out-of-order events | Order by sequence or event time, never by arrival. `MERGE` updates guarded by `s.<seq> > t.<seq>` |
| Deletes (`op == 'D'`) | Soft delete (`is_deleted`), so a late older event can't resurrect the key. Current view: `WHERE NOT is_deleted` |
| Null key / failed checks | Route to `<table>_quarantine` with a `_reason`; never drop silently |
| Nulls / missing attributes | Keep them as `NULL` unless the GOAL says otherwise |
| Orphan FK | The dimension gets a generic member (`0` / `'UNKNOWN'`) in its data cell from the start |

## Step 1: table definitions, immediately

**One `%sql` cell**, parent tables first. `CREATE OR REPLACE TABLE`, with a `COMMENT` on the table and on every column. A `PRIMARY KEY` on the natural key, with **`NOT NULL` only on the PK columns** (the raw data has nulls). PK and FK are informational, not enforced. An FK column has **the same name** as the PK it references. Keys not given? Infer them and mark them `-- assumed`. Types: IDs `BIGINT`/`INT`, money `DECIMAL(10,2)`, timestamps `TIMESTAMP`.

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
  op         STRING                 COMMENT 'Change type: U = upsert, D = delete',
  CONSTRAINT sales_pk       PRIMARY KEY (txn_id),
  CONSTRAINT sales_store_fk FOREIGN KEY (store_id) REFERENCES nov26_experiments.nov26_main.stores (store_id)
) COMMENT 'POS sales input table: one row per transaction line version (PK informational, versions and deletes included)';
```

To rebuild a parent while a child exists, drop the child first. If DATA already describes the synthetic data, write Step 2 straight away. Otherwise ask one line:

> Keys OK (PK `txn_id`, `stores.store_id`; FK `sales.store_id → stores.store_id`)? Should I insert synthetic data?

## Step 2: synthetic data with issues (~0.5K rows)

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
FROM range(1, 501);
```

```sql
-- inject known issues
INSERT OVERWRITE nov26_experiments.nov26_main.sales
SELECT txn_id,
       IF(pmod(xxhash64(txn_id,'n1'), 50) == 0, NULL, store_id),   -- missing FK ~2%
       product_id, qty,
       IF(pmod(xxhash64(txn_id,'n2'), 50) == 0, NULL, unit_price), -- null attribute ~2%
       txn_ts, 'U'
FROM sales_base
UNION ALL
SELECT txn_id, store_id, product_id, qty + 1, unit_price, txn_ts, 'U'                 -- PK clash, same ts ~5%
FROM sales_base WHERE pmod(xxhash64(txn_id,'d'), 20) == 0
UNION ALL
SELECT txn_id, store_id, product_id, qty, unit_price, txn_ts - INTERVAL 2 DAYS, 'U'   -- late, older version ~4%
FROM sales_base WHERE pmod(xxhash64(txn_id,'l'), 25) == 0
UNION ALL
SELECT txn_id, store_id, product_id, qty, unit_price, txn_ts + INTERVAL 1 HOUR, 'D'   -- delete, latest event ~4%
FROM sales_base WHERE pmod(xxhash64(txn_id,'x'), 25) == 0;
```

## Step 3: GOAL, decomposed

Read the source through a temp view (`<table>_src`), so the same cells run on the TEST rows and on the real table.

```sql
CREATE OR REPLACE TEMP VIEW sales_src AS SELECT * FROM nov26_experiments.nov26_main.sales;
```

```sql
-- grain: one row per txn_id (latest version)
CREATE OR REPLACE TEMP VIEW sales_latest AS
SELECT * FROM sales_src
WHERE txn_id IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY txn_id ORDER BY txn_ts DESC, qty DESC) == 1;  -- tie: higher qty wins (assumed)
```

Persist with `CREATE OR REPLACE TABLE` (comments, PK) + `INSERT OVERWRITE ... SELECT`. Incremental loads use `MERGE`:

```sql
MERGE INTO <target> t USING <source_latest> s ON t.<pk> == s.<pk>
WHEN MATCHED AND s.<seq> > t.<seq> THEN UPDATE SET <cols>, is_deleted = (s.op == 'D')            -- newer wins, D included
WHEN NOT MATCHED THEN INSERT (<pk>, <cols>, is_deleted) VALUES (s.<pk>, s.<cols>, s.op == 'D');  -- D kept as tombstone
```

## TEST (only when the prompt has a TEST section)

A tiny inline input (**≤ 8 rows**) as `<table>_src` → run the Step 3 cells unchanged → expected vs actual.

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
-- expected vs actual (to_json: NULL fields compare equal, a missing side doesn't)
SELECT coalesce(e.txn_id, a.txn_id) AS txn_id,
       struct(e.*) AS expected, struct(a.*) AS actual,
       IF(to_json(struct(e.*)) == to_json(struct(a.*)), 'PASS', 'FAIL') AS result
FROM expected e FULL OUTER JOIN actual a ON e.txn_id == a.txn_id
ORDER BY txn_id;
```

## Join default

"Join A and B" means **`A LEFT JOIN B USING (<FK columns>)`**. With no FK, join on **all the columns with the same name** in A and B. Put the keys in a `-- join:` comment. PySpark: `a.join(b, on=[...], how="left")`.

## Code style in cells

* Decompose step by step: read → join → enrich → aggregate → window → final select. One logical step per block, each with a one-line comment saying what it does.
* State the grain: every read, join and aggregation gets a `-- grain:` / `# grain:` comment saying what one row is (for joins and aggregations, the **output** grain).
* Mark shuffle-avoiding or skew-fixing choices with a one-line `perf:` comment:
  * `perf: broadcast small dim — big side never shuffles` (SQL: `SELECT /*+ BROADCAST(stores) */ ...`)
  * `perf: aggregate before window — bounds partition size`
  * `perf: salt the hot key — spreads skewed join/group partitions`
  * `perf: two-stage countDistinct — bounds memory on hot groups`
* `--` comments in `%sql` cells, `#` in Python cells.

## Communication

I drive; you propose. Build mode: code only; the only prose is the one-line closing question. Review mode: the `code_review_skill` table.
