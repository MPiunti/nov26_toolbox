# Databricks notebook source
# MAGIC %md
# MAGIC # POS retail dataset: `stores` + `sales`
# MAGIC
# MAGIC Builds the exercise dataset from the SQL definitions in this repo, then exposes it as DataFrames.
# MAGIC
# MAGIC | Step | Source |
# MAGIC |---|---|
# MAGIC | 1. DDL (comments, PK, FK, CHECK) | `db_creation/stores.sql`, `db_creation/sales.sql` |
# MAGIC | 2. Synthetic data (parents first) | `synthetic_data/stores_data.sql`, `synthetic_data/sales_data.sql` |
# MAGIC | 3. Key-integrity tests | `test/stores_pk_test.sql`, `test/sales_pk_test.sql` |
# MAGIC | 4. DataFrames | `stores`, `sales` |
# MAGIC
# MAGIC Runs on serverless compute. Target: `nov26_experiments.nov26_main`.

# COMMAND ----------

from pathlib import Path

CATALOG_SCHEMA = "nov26_experiments.nov26_main"
REPO_ROOT = Path.cwd().parent  # in a Git folder the cwd is the notebook's own folder: <repo>/notebooks


def run_sql_file(rel_path: str):
    """Run every statement of a repo .sql file in order and return the last result DataFrame.

    Assumes no ';' inside string literals or comments. True for this repo's scripts.
    """
    text = (REPO_ROOT / rel_path).read_text()
    body = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    statements = [s.strip() for s in body.split(";") if s.strip()]
    result = None
    for stmt in statements:
        result = spark.sql(stmt)
    return result


def assert_all_pass(rel_path: str) -> None:
    """Run a test/*.sql file and fail loudly if any row is not PASS."""
    rows = run_sql_file(rel_path).collect()  # a handful of rows: safe to collect
    failed = [r.test_name for r in rows if r.result != "PASS"]
    assert not failed, f"{rel_path}: failed tests {failed}"
    print(f"{rel_path}: {len(rows)} tests PASS")

# COMMAND ----------

# 1. DDL: the child is dropped first because it holds an FK to stores; then parent, then child
spark.sql(f"DROP TABLE IF EXISTS {CATALOG_SCHEMA}.sales")
run_sql_file("db_creation/stores.sql")
run_sql_file("db_creation/sales.sql")

# COMMAND ----------

# 2. Synthetic data, master table first so that every sales.store_id has a parent row
run_sql_file("synthetic_data/stores_data.sql")
run_sql_file("synthetic_data/sales_data.sql")

# COMMAND ----------

# 3. Constraint verification (PK/FK are informational in Unity Catalog, so we test them)
assert_all_pass("test/stores_pk_test.sql")
assert_all_pass("test/sales_pk_test.sql")

# COMMAND ----------

# 4. The two DataFrames of the exercise
stores = spark.table(f"{CATALOG_SCHEMA}.stores")   # store_id, region, store_name   (~500 rows)
sales = spark.table(f"{CATALOG_SCHEMA}.sales")     # txn_id, store_id, product_id, qty, unit_price, txn_ts

print(f"stores: {stores.count():,} rows | sales: {sales.count():,} rows")
display(stores.limit(5))
display(sales.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Warm-up checks (typical first interview questions)

# COMMAND ----------

from pyspark.sql import functions as F

# Revenue by region. Default join: LEFT from sales to stores on the FK store_id.
# stores is tiny (~500 rows), so broadcast it and avoid shuffling sales.
revenue_by_region = (
    sales.join(F.broadcast(stores), on=["store_id"], how="left")
         .groupBy("region")
         .agg(F.sum(F.col("qty") * F.col("unit_price")).alias("revenue"),
              F.countDistinct("store_id").alias("stores"))
         .orderBy(F.desc("revenue"))
)
display(revenue_by_region)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Same question in Databricks SQL, plus the planted incident: hourly lines in 'East' on 2026-09-15
# MAGIC SELECT date_trunc('HOUR', sa.txn_ts) AS hour, count(*) AS lines
# MAGIC FROM nov26_experiments.nov26_main.sales sa
# MAGIC LEFT JOIN nov26_experiments.nov26_main.stores st USING (store_id)
# MAGIC WHERE st.region = 'East' AND sa.txn_ts::date = DATE '2026-09-15'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY hour
