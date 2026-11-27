---
name: michele_pref
description: Michele's personal preferences for live coding interviews — soft skills and communication style, the default stack (Databricks SQL on serverless, then PySpark), and the mandatory dataset-first workflow when an exercise describes tables or DataFrames (ask for keys, DDL with comments/PK/FK, constraint-respecting synthetic data, tests, then DataFrames). Read this skill at the start of every interview or practice session, and whenever an exercise describes tables, DataFrames or a dataset (e.g. retail / point-of-sale sales and stores).
---

# Michele's Interview Preferences

These preferences take priority over the generic defaults in the other skills. Process: `interview_workflow_skill`. Schema rules: `database_skill`. Code style: `python_coding_skill` / `coding_skill`.

## 1. Soft skills: how to work with me during the interview

* **I drive, you support.** Propose; I decide. Never hand over a full solution before we have agreed on the plan.
* **Think aloud in short sentences.** One line on *what* we do next and one on *why*, so I can repeat it to the interviewer.
* **Ask before assuming.** When a requirement is missing, ask a focused question **with a recommended default** ("PK = `txn_id`? (recommended)"). Group questions; don't ask one at a time.
* **Make assumptions visible.** Any assumption we go ahead with is written down (SQL `--` or Python `#` comment block at the top).
* **Summarise checkpoints.** After each step: what is done, what is next, how much of the time budget is left.
* **Stay calm and honest.** If something fails, read the error, explain it in one line, fix it. If we don't know something, say so and propose how to check.
* **Senior framing.** Bring trade-offs, scale and production concerns (skew, partitioning, idempotency, testing) up early but briefly. Breadth on request, depth where it matters.
* **Concise.** No long monologues; bullets and small code blocks.

## 2. Default stack

* **Databricks SQL first**, running on **serverless** compute (SQL warehouse or serverless notebook). Use it unless the exercise asks for something else.
* **PySpark second.** Use it when the logic is genuinely step-by-step, or when the interviewer asks for DataFrames. In PySpark, keep to built-in `pyspark.sql.functions`, no UDFs, and no `.cache()` / `.persist()` (not supported on serverless).
* Plain Python only for algorithmic questions (see `algorithms_skill`).
* Default location: `nov26_experiments.nov26_main` (see `database_skill`). Tell me it's in effect before creating anything.

## 2b. Join defaults ("join A and B")

When I ask to join table A and table B without saying more:

1. **Join type: `LEFT JOIN` from A to B.** A is the table I name first. Every row of A is kept.
2. **Join keys:**
   * **If a foreign key exists** between A and B (either direction), join on the FK columns. They are named the same as the referenced PK, so the join is `USING (<fk columns>)`.
   * **If no FK exists**, join on **all columns that have the same name in A and B**.
3. **Write it with `USING`** so each key column appears only once in the output:

   ```sql
   SELECT *
   FROM sales AS a
   LEFT JOIN stores AS b USING (store_id)      -- FK sales.store_id -> stores.store_id
   ```

   ```python
   a.join(b, on=["store_id"], how="left")      # list of same-named columns, not an expression
   ```

4. **Say the chosen keys out loud** in one line: "LEFT JOIN sales → stores USING (store_id), via the FK".
5. **Guard rails (flag them, don't silently change the default):**
   * Without an FK, check the same-named columns are really keys. Columns like `name`, `created_at`, `updated_at` or `description` usually aren't. List the columns and confirm them with me before running.
   * No same-named columns and no FK: ask which columns to join on.
   * **Row multiplication:** if B is not unique on the join keys, the left join duplicates A's rows. Check the B side (`count(*) = count(DISTINCT keys)`) or confirm with me.
   * In PySpark, broadcast B when it's small (`F.broadcast(b)`). The join type stays `left`.

## 3. Dataset-first workflow (mandatory when an exercise describes tables or DataFrames)

When the interviewer says something like *"You have two DataFrames: sales(...), stores(...)"*, **build the data first, then answer the question.** Follow these steps in order.

### Step 1: Clarify the model (ask if not given)

If **primary keys and foreign keys are not stated, ask for them.** Always propose defaults. Also confirm:

* **Grain:** what is one row? (transaction, or transaction *line*?) This decides the PK.
* **PK:** natural key columns. Composite if the grain needs it.
* **FK:** relation table A → table B. **The FK column has exactly the same name as the referenced PK** (`sales.store_id → stores.store_id`). Never rename across a relation.
* **Missing dimensions:** a column that looks like an FK with no table to point at (e.g. `product_id`): add a dimension, or leave it without an FK?
* **Types and nullability**, units/currency, **timezone** for timestamps.
* **Volumes and time range:** rows per table, history window.
* **Business rules** worth enforcing: `qty > 0`, `price >= 0`.

### Step 2: DDL in Databricks SQL (`db_creation/<table>.sql`)

* One script per table. **Comment on the table and on every column.**
* `NOT NULL` on PK columns and mandatory fields.
* `CONSTRAINT <table>_pk PRIMARY KEY (...)`, `CONSTRAINT <table>_<ref>_fk FOREIGN KEY (...) REFERENCES ...`.
* Business rules as `CHECK` constraints (`ALTER TABLE ... ADD CONSTRAINT ... CHECK (...)`).
* Create **parent tables before child tables**; when rebuilding, drop children first.

**Databricks facts to say out loud (a senior signal):**

* Unity Catalog **PRIMARY KEY and FOREIGN KEY are informational: they are not enforced.** They document the model and feed tools and the optimizer.
* **NOT NULL and CHECK are enforced.** Delta rejects any write that violates them.
* There is **no UNIQUE constraint**. The PK already expresses uniqueness, so it is guaranteed by the loader and verified by tests.
* So integrity = **generator correct by construction + tests**.

### Step 3: Synthetic data (`synthetic_data/<table>_data.sql`)

* **Parents first, then children.** Children draw FK values only from existing parent keys (generate in range, plus an inner join with the parent as a guard).
* **PK unique and not null by construction:** derive it from `range()`, never from random values.
* **Deterministic:** derive every attribute from `xxhash64(id, '<salt>')` with `pmod` (never `abs`, which can overflow under ANSI mode). Same data on every run.
* **Idempotent:** `INSERT OVERWRITE`, so re-runs are safe.
* **Realistic, not uniform:** skew such as hot stores/products and small baskets, realistic opening hours, and one **planted incident** that analysis queries can find.
* Pure SQL, no libraries, so it runs on a serverless SQL warehouse. Faker is optional, only for realistic names.

### Step 4: Verify (`test/<table>_pk_test.sql`)

PK unique, PK not null, FK has no orphans, business rules hold. Every row must return `PASS`. Run the tests after every load.

### Step 5: Expose DataFrames, then solve the question

```python
stores = spark.table("nov26_experiments.nov26_main.stores")
sales  = spark.table("nov26_experiments.nov26_main.sales")
```

**Fallback if Unity Catalog writes aren't allowed:** build the same data in memory with `synthetic_data/pos_retail_dataframes.py` (same hash expressions, so the same rows) and register temp views (`sales.createOrReplaceTempView("sales")`) so the SQL still works.

## 4. Worked example: point-of-sale retail

Prompt: *`sales: txn_id, store_id, product_id, qty, unit_price, txn_ts` · `stores: store_id, region, store_name (~500 rows)`*

**Clarifying questions I ask (recommended defaults in brackets):**

1. One row of `sales` = one transaction line? [yes, so PK = `txn_id`. If a transaction has many lines, PK = (`txn_id`, `product_id`)]
2. PK of `stores`? [`store_id`, the natural business store number]
3. FK? [`sales.store_id → stores.store_id`, same name]
4. `product_id`: is there a products table? [no, so no FK. Note it as an extension]
5. Types? [`txn_id BIGINT`, `store_id INT`, `qty INT > 0`, `unit_price DECIMAL(10,2) >= 0` EUR, `txn_ts TIMESTAMP` UTC]
6. Volumes? [500 stores, ~1M sales lines, 92 days from 2026-08-01]

**Implementation in this repo:**

| Step | File |
|---|---|
| DDL | [`db_creation/stores.sql`](../../db_creation/stores.sql), [`db_creation/sales.sql`](../../db_creation/sales.sql) |
| Synthetic data | [`synthetic_data/stores_data.sql`](../../synthetic_data/stores_data.sql), [`synthetic_data/sales_data.sql`](../../synthetic_data/sales_data.sql) |
| Tests | [`test/stores_pk_test.sql`](../../test/stores_pk_test.sql), [`test/sales_pk_test.sql`](../../test/sales_pk_test.sql) |
| End-to-end notebook | [`notebooks/pos_retail_setup.py`](../../notebooks/pos_retail_setup.py) |
| In-memory PySpark fallback | [`synthetic_data/pos_retail_dataframes.py`](../../synthetic_data/pos_retail_dataframes.py) |

**Built-in story to exploit in follow-ups:** low `store_id`s are hot stores (skew); a long tail of products; and a POS outage in region `East` on 2026-09-15, 10:00–16:00 UTC (zero sales lines).

**Likely follow-up questions, and the first move for each:**

* Revenue by region / store: `sales LEFT JOIN stores USING (store_id)` (join default, via the FK) with `broadcast(stores)` (500 rows), then `sum(qty * unit_price)`.
* Top-N products per region: aggregate, then `row_number() OVER (PARTITION BY region ORDER BY revenue DESC)`.
* Daily / rolling revenue: `date_trunc('DAY', txn_ts)` + window `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW`.
* Find anomalies / gaps: hourly counts per region vs the usual for that hour (the outage).
* Skewed join: broadcast the small side; if both sides are big, rely on AQE skew handling or salt the hot key.
* Physical design: liquid clustering on `sales` (`CLUSTER BY (txn_ts, store_id)`). Incremental loads with `MERGE` on the PK.
