"""In-memory PySpark version of the POS retail dataset (stores + sales).

Use when Unity Catalog writes are not possible (e.g. a scratch interview workspace).
It uses the same hash expressions as synthetic_data/*.sql, so it produces the same rows.
Constraints (PK unique/not null, FK, qty > 0, unit_price >= 0) hold by construction.
Serverless-safe: no .cache(), no UDFs, no driver loops.

    from pos_retail_dataframes import build_pos_dataframes
    stores, sales = build_pos_dataframes(spark)
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

N_STORES = 500
N_PRODUCTS = 2_000
START_TS = "2026-08-01 00:00:00"
N_DAYS = 92


def _u(col: str, salt: str) -> Column:
    """Deterministic pseudo-uniform value in [0, 1) derived from col + salt."""
    return F.pmod(F.xxhash64(F.col(col), F.lit(salt)), F.lit(1_000_000)) / F.lit(1_000_000.0)


def _h(col: str, salt: str, modulo: int) -> Column:
    """Deterministic non-negative integer in [0, modulo)."""
    return F.pmod(F.xxhash64(F.col(col), F.lit(salt)), F.lit(modulo))


def build_stores(spark: SparkSession, n_stores: int = N_STORES) -> DataFrame:
    """stores(store_id INT, region STRING, store_name STRING), store_id = 1..n_stores."""
    r = _h("id", "region", 100)
    region = (F.when(r < 30, "North").when(r < 55, "South").when(r < 75, "East")
               .when(r < 90, "West").otherwise("Central"))
    return spark.range(1, n_stores + 1).select(
        F.col("id").cast("int").alias("store_id"),
        region.alias("region"),
        F.concat(F.lit("Store "), F.lpad(F.col("id").cast("string"), 3, "0")).alias("store_name"),
    )


def build_sales(spark: SparkSession, stores: DataFrame, n_rows: int = 1_000_000,
                n_stores: int = N_STORES) -> DataFrame:
    """sales(txn_id, store_id, product_id, qty, unit_price, txn_ts): skewed, with an East-region outage."""
    seconds = (_h("id", "day", N_DAYS) * 86400
               + (F.lit(8) + _h("id", "hour", 13)) * 3600
               + _h("id", "sec", 3600))
    lines = spark.range(1, n_rows + 1).select(
        F.col("id").alias("txn_id"),
        (1 + F.floor(n_stores * F.pow(_u("id", "store"), 2))).cast("int").alias("store_id"),
        (1 + F.floor(N_PRODUCTS * F.pow(_u("id", "product"), 3))).cast("int").alias("product_id"),
        (1 + F.floor(5 * F.pow(_u("id", "qty"), 3))).cast("int").alias("qty"),
        (F.to_timestamp(F.lit(START_TS)) + F.make_dt_interval(secs=seconds.cast("int"))).alias("txn_ts"),
    )
    price = (F.lit(1.99) + _h("product_id", "price", 9800) / 100).cast("decimal(10,2)")
    outage = ((F.col("region") == "East")
              & (F.col("txn_ts") >= F.to_timestamp(F.lit("2026-09-15 10:00:00")))
              & (F.col("txn_ts") < F.to_timestamp(F.lit("2026-09-15 16:00:00"))))
    return (lines.join(F.broadcast(stores.select("store_id", "region")), "store_id")  # FK guard
                 .where(~outage)
                 .select("txn_id", "store_id", "product_id", "qty",
                         price.alias("unit_price"), "txn_ts"))


def build_pos_dataframes(spark: SparkSession, n_sales: int = 1_000_000) -> tuple[DataFrame, DataFrame]:
    """Return (stores, sales) as in-memory DataFrames."""
    stores = build_stores(spark)
    return stores, build_sales(spark, stores, n_sales)
