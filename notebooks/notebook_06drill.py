# Databricks notebook source
# MAGIC %md
# MAGIC # Drill 06 — Review: hotel bookings pipeline
# MAGIC
# MAGIC **Customer:** a hotel group with 4 hotels in Rome, Milan, Berlin and Lisbon.
# MAGIC
# MAGIC **Business request:** *"A self-service dashboard with **daily bookings, net revenue and cancellation rate per hotel**. Revenue must exclude cancelled bookings."*
# MAGIC
# MAGIC **Situation:** a data engineer built this pipeline with an AI agent. It runs without errors and has been in production for two weeks, scheduled every morning. Finance says *"the revenue doesn't match our booking system"*, and the platform team says *"the job and the bronze table keep growing"*.
# MAGIC
# MAGIC **Raw events** (JSON lines in a Volume): `event_id, booking_id, hotel_id, guest_id, status, amount_eur, promo_code, event_ts`
# MAGIC * `status`: `BOOKED` → optionally `MODIFIED` (new amount) → optionally `CANCELLED`
# MAGIC * `event_ts` is ISO 8601 **with an offset**: the website sends hotel local time (`+01:00` / `+00:00`), the call centre sends UTC (`Z`)
# MAGIC * `promo_code` is optional
# MAGIC
# MAGIC **Your task (40 minutes):** cell 1 is given setup and is **not** under review. Review cells 2, 3 and 4.

# COMMAND ----------

# Cell 1 — GIVEN SETUP (not under review): hotels dimension + raw JSON events in the Volume
import json

CATALOG_SCHEMA = "nov26_experiments.nov26_main"
RAW = "/Volumes/nov26_experiments/nov26_main/volume_exp/raw/booking_events"

spark.sql(f"""
CREATE OR REPLACE TABLE {CATALOG_SCHEMA}.hotels (
  hotel_id STRING NOT NULL, hotel_name STRING, city STRING, country STRING,
  CONSTRAINT hotels_pk PRIMARY KEY (hotel_id))""")
spark.sql(f"""
INSERT OVERWRITE {CATALOG_SCHEMA}.hotels VALUES
  ('H-01', 'Roma Centro',  'Rome',   'Italy'),
  ('H-02', 'Milano Duomo', 'Milan',  'Italy'),
  ('H-03', 'Berlin Mitte', 'Berlin', 'Germany'),
  ('H-04', 'Lisboa Baixa', 'Lisbon', 'Portugal')""")

OFFSET = {"H-01": "+01:00", "H-02": "+01:00", "H-03": "+01:00", "H-04": "+00:00", "H-99": "+01:00"}
files = {"day1": [], "day2": []}
n = 0

def ev(file, booking_id, hotel_id, guest_id, status, amount, promo, ts):
    global n
    n += 1
    files[file].append({"event_id": f"ev-{n:04d}", "booking_id": booking_id, "hotel_id": hotel_id,
                        "guest_id": guest_id, "status": status, "amount_eur": amount,
                        "promo_code": promo, "event_ts": ts})

# 30 regular bookings over two days (website, hotel local time)
for i in range(1, 31):
    b, h = f"B-{1000 + i}", f"H-0{1 + i % 4}"
    day, file = ("28", "day1") if i <= 15 else ("29", "day2")
    ev(file, b, h, 100 + i, "BOOKED", float(80 + (i * 37) % 220),
       None if i % 3 == 0 else "WINTER10", f"2026-11-{day}T{8 + i % 12:02d}:10:00{OFFSET[h]}")

# call centre events (UTC) and other real-life cases
ev("day1", "B-1001", "H-02", 101, "MODIFIED", 250.0, "WINTER10", "2026-11-28T08:40:00Z")   # +01:00 hotel: 40 min after booking
ev("day1", "B-1005", "H-02", 105, "BOOKED", float(80 + (5 * 37) % 220), "WINTER10", "2026-11-28T13:10:00+01:00")  # gateway retry
files["day1"].append(dict(files["day1"][4]))                                                # exact copy of B-1005 BOOKED
ev("day2", "B-1007", "H-04", 107, "CANCELLED", float(80 + (7 * 37) % 220), "WINTER10", "2026-11-29T10:00:00Z")
ev("day1", "B-1008", "H-01", 108, "CANCELLED", float(80 + (8 * 37) % 220), "WINTER10", "2026-11-28T18:00:00+01:00")
ev("day1", "B-1040", "H-99", 140, "BOOKED", 320.0, "WINTER10", "2026-11-28T11:00:00+01:00")     # hotel opened this week
ev("day1", None,     "H-01", 141, "BOOKED", 90.0,  "WINTER10", "2026-11-28T12:00:00+01:00")
ev("day2", "B-1041", "H-01", 142, "BOOKED", 210.0, "WINTER10", "2026-11-29T00:30:00+01:00")     # just after midnight in Rome
ev("day1", "B-1012", "H-01", 112, "MODIFIED", 200.0, "WINTER10", "2026-11-28T10:00:00Z")
ev("day2", "B-1012", "H-01", 112, "MODIFIED", 150.0, "WINTER10", "2026-11-28T09:30:00Z")        # older change, arrives a day late

dbutils.fs.mkdirs(RAW)
for name, rows in files.items():
    dbutils.fs.put(f"{RAW}/bookings_{name}.json", "\n".join(json.dumps(r) for r in rows) + "\n", overwrite=True)
print({k: len(v) for k, v in files.items()})

# COMMAND ----------

# Cell 2 — BRONZE (under review)
from datetime import date
from pyspark.sql import functions as F

BRONZE = f"{CATALOG_SCHEMA}.bronze_booking"
CHK = f"/Volumes/nov26_experiments/nov26_main/volume_exp/_chk/bronze_booking_{date.today()}"
SCHEMA = ("event_id STRING, booking_id STRING, hotel_id STRING, guest_id INT, status STRING, "
          "amount_eur DOUBLE, promo_code STRING, event_ts STRING")

spark.sql(f"CREATE TABLE IF NOT EXISTS {BRONZE} ({SCHEMA}, _ingest_ts TIMESTAMP, _record_id STRING)")

def to_bronze(batch_df, batch_id):
    out = (batch_df
           .withColumn("_ingest_ts", F.current_timestamp())
           .withColumn("_record_id", F.sha2(F.to_json(F.struct("*")), 256)))  # content hash for idempotency
    out.createOrReplaceTempView("incoming")
    out.sparkSession.sql(f"""
        MERGE INTO {BRONZE} t USING incoming s
        ON t._record_id = s._record_id
        WHEN NOT MATCHED THEN INSERT *""")

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(SCHEMA)
    .load(RAW)
    .writeStream
    .foreachBatch(to_bronze)
    .option("checkpointLocation", CHK)
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

# COMMAND ----------

# Cell 3 — SILVER (under review): latest state per booking
from pyspark.sql.window import Window

SILVER = f"{CATALOG_SCHEMA}.silver_booking"
HOTELS = f"{CATALOG_SCHEMA}.hotels"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER} (
  booking_id STRING NOT NULL, hotel_id STRING, guest_id INT, status STRING, amount_eur DOUBLE,
  promo_code STRING, event_ts STRING, hotel_name STRING, city STRING)""")

w = Window.partitionBy("booking_id").orderBy(F.col("event_ts").desc())

latest = (spark.table(BRONZE)
          .dropna()
          .withColumn("rn", F.row_number().over(w))
          .filter("rn = 1").drop("rn")
          .join(F.broadcast(spark.table(HOTELS)), "hotel_id")
          .select("booking_id", "hotel_id", "guest_id", "status", "amount_eur",
                  "promo_code", "event_ts", "hotel_name", "city"))
latest.createOrReplaceTempView("latest")

spark.sql(f"""
MERGE INTO {SILVER} t USING latest s ON t.booking_id = s.booking_id
WHEN MATCHED AND s.status = 'CANCELLED' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# Cell 4 — GOLD (under review): the dashboard table
GOLD = f"{CATALOG_SCHEMA}.gold_hotel_daily"

daily = (spark.table(SILVER)
         .withColumn("booking_date", F.to_date("event_ts"))
         .groupBy("booking_date", "hotel_name", "city")
         .agg(F.count("booking_id").alias("bookings"),
              F.sum("amount_eur").alias("revenue_eur"),
              F.avg(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancellation_rate")))

daily.write.mode("append").saveAsTable(GOLD)
display(spark.table(GOLD).orderBy("booking_date", "hotel_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Deliverables
# MAGIC
# MAGIC 1. **Run cells 1–4, then run cells 2–4 a second time** (it's scheduled daily, so a re-run is normal).
# MAGIC 2. Review with Genie if you like, but **check its claims**.
# MAGIC 3. For every issue: **line → problem → impact → fix**, and tag each claim as *verified* (you ran something) or *reasoned*.
# MAGIC 4. **Top 3 by business impact**, linked to the two complaints (finance and platform team).
# MAGIC 5. **The message to the customer**: honest first, then the fix, the pitch and one question.
# MAGIC
# MAGIC Not everything in cells 2–4 is wrong. Calling a correct line a bug costs points.
