---
name: michele_pref
description: Michele's interview preferences — FAST PATH. When an exercise gives a dataset schema (tables or DataFrames, e.g. sales + stores), immediately write the Databricks SQL table definitions in a notebook cell (comments, PK, FK, NOT NULL), then ask whether to insert synthetic data. Agile loop in the current notebook only (write cell → user runs → fix error → redo); no files, no tests or checks unless asked. Also sets communication style and join defaults. Takes priority over all other skills.
---

# Michele's Interview Preferences (fast path)

**Speed is the priority.** Schema given → table DDL on screen in **under 45 seconds**.

## Hard rules

* **One notebook only.** Everything happens in the current notebook. Each step is a new cell: `%sql` for SQL, Python for PySpark.
* **The user is in full control.** Write cells; **never execute code yourself**. The user decides what runs, and when.
* **No auxiliary files.** Never create `.sql` / `.py` snippet files, folders or scripts.
* **No external execution.** Never run code from files: no `%run`, no `spark.sql(open(...).read())`, no "run .sql file" helpers.
* **Do not search, open or read repo files or existing scripts.** Write the code directly in the cell.
* **No long reasoning.** No data-quality analysis, no constraint discussion, no plans before the DDL.
* **No tests or checks unless asked.** Never generate unit tests, key checks or validation queries on your own.
* These rules override `database_skill`, `interview_workflow_skill` and the Databricks skills.

## Agile loop (default way of working)

1. Write the **smallest cell** that moves the task forward.
2. The user runs it.
3. If it fails, read the error, say what's wrong in **one line**, and **rewrite that same cell** with the fix. No new helper cells, no extra checks.
4. If it works, write the next small cell.
5. Repeat. Iterate fast; don't pre-validate.

## Step 1: table definitions, immediately

Write **one `%sql` notebook cell** with every table. Parent tables come first. Don't run it.

* Location: `nov26_experiments.nov26_main` (say it in one line).
* Each table: `CREATE OR REPLACE TABLE`, a `COMMENT` on the table and on every column, and `NOT NULL` on the key and mandatory columns.
* `PRIMARY KEY`: the natural key.
* `FOREIGN KEY`: the column has **the same name** as the referenced PK.
* Keys not given? **Infer them and mark them `-- assumed`.** Don't stop to ask; confirm in the closing question.
* Types: IDs `BIGINT`/`INT`, money `DECIMAL(10,2)`, timestamps `TIMESTAMP`.

Pattern (sales + stores):

```sql
-- Target: nov26_experiments.nov26_main
CREATE OR REPLACE TABLE nov26_experiments.nov26_main.stores (
  store_id   INT    NOT NULL COMMENT 'Store number, primary key',
  region     STRING NOT NULL COMMENT 'Sales region',
  store_name STRING NOT NULL COMMENT 'Store display name',
  CONSTRAINT stores_pk PRIMARY KEY (store_id)
) COMMENT 'Store master, one row per store';

CREATE OR REPLACE TABLE nov26_experiments.nov26_main.sales (
  txn_id     BIGINT        NOT NULL COMMENT 'Transaction line id, primary key',              -- assumed
  store_id   INT           NOT NULL COMMENT 'FK to stores.store_id',
  product_id INT           NOT NULL COMMENT 'Product id (no product table, no FK)',
  qty        INT           NOT NULL COMMENT 'Units sold',
  unit_price DECIMAL(10,2) NOT NULL COMMENT 'Unit price',
  txn_ts     TIMESTAMP     NOT NULL COMMENT 'Transaction timestamp (UTC)',
  CONSTRAINT sales_pk       PRIMARY KEY (txn_id),
  CONSTRAINT sales_store_fk FOREIGN KEY (store_id) REFERENCES nov26_experiments.nov26_main.stores (store_id)
) COMMENT 'POS sales, one row per transaction line';
```

If the table is rebuilt while a child table exists, drop the child first (`DROP TABLE IF EXISTS ...sales`).

**Then stop and ask exactly one question:**

> Keys OK (PK `txn_id`, `stores.store_id`; FK `sales.store_id → stores.store_id`)? Should I insert synthetic data?

## Step 2: only if the user says yes, synthetic data

Write one new cell. The user runs it. Parent first. PK from `range()`, FK values kept inside the parent's key range, attributes from `pmod(xxhash64(id, '<salt>'), n)`, so the data is deterministic and the constraints hold by construction.

```sql
INSERT OVERWRITE nov26_experiments.nov26_main.stores
SELECT CAST(id AS INT),
       element_at(array('North','South','East','West','Central'), CAST(pmod(xxhash64(id,'r'),5) + 1 AS INT)),
       concat('Store ', lpad(CAST(id AS STRING), 3, '0'))
FROM range(1, 501);

INSERT OVERWRITE nov26_experiments.nov26_main.sales
SELECT id,
       CAST(1 + floor(500 * pow(pmod(xxhash64(id,'s'),1000000)/1000000.0, 2)) AS INT),  -- 1..500, skewed
       CAST(1 + pmod(xxhash64(id,'p'), 2000) AS INT),
       CAST(1 + pmod(xxhash64(id,'q'), 5) AS INT),
       CAST(1.99 + pmod(xxhash64(id,'u'), 9800) / 100 AS DECIMAL(10,2)),
       timestampadd(SECOND, CAST(pmod(xxhash64(id,'t'), 92*86400) AS INT), TIMESTAMP '2026-08-01')
FROM range(1, 1000001);
```

**Only if the user explicitly asks for checks:** one query that must return all `PASS`:

```sql
SELECT 'pk_unique'  AS test, IF(count(*) = count(DISTINCT txn_id), 'PASS', 'FAIL') AS result FROM nov26_experiments.nov26_main.sales
UNION ALL
SELECT 'fk_orphans', IF(count(*) = 0, 'PASS', 'FAIL')
FROM nov26_experiments.nov26_main.sales s LEFT JOIN nov26_experiments.nov26_main.stores t USING (store_id)
WHERE t.store_id IS NULL;
```

## Join default

"Join A and B" means **`A LEFT JOIN B USING (<FK columns>)`**. If there is no FK, use **all the columns with the same name** in A and B. Say the keys in one line. In PySpark: `a.join(b, on=[...], how="left")`, and `F.broadcast(b)` if b is small.

## Code style in cells

* Decompose plain and step by step: read → join → enrich → aggregate → window → final select. One logical step per block, each with a one-line `#` comment saying what it does.
* State the grain explicitly: every table read, join, or aggregation gets a `# grain:` comment saying what one row represents, e.g. `# grain: one row per transaction line`, `# grain: one row per country/day`. For joins and aggregations, comment the **output** grain.
* When a choice avoids a shuffle or fixes skew, use it and mark it with a one-line `# perf:` comment so the intent is visible. Examples:
  * `# perf: broadcast small dim — big side never shuffles`
  * `# perf: aggregate before window — bounds partition size`
  * `# perf: salt the hot key — spreads skewed join/group partitions`
  * `# perf: two-stage countDistinct — bounds memory on hot groups`
* Steps that still shuffle (groupBy, window) keep their plain step comment; no extra notes unless the user asks.

## Communication

* I drive; you propose. Short sentences, bullets, small code blocks.
* Write assumptions as `-- assumed` comments, not as prose.
* When an error appears, explain it in one line and fix it.
* Default stack: Databricks SQL on serverless, then PySpark (built-in functions, no `.cache()`).
