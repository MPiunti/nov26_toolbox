# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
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

# MAGIC %md
# MAGIC ### data - say out loud : 
# MAGIC Two things you asked about that are not in this cell: no malformed event_ts is injected (all timestamps parse; the "malformed" behavior downstream comes from the mixed Z/+01:00 formats being compared and bucketed as naive strings) — say the word if you want a malformed_value row added to the fixture. And nulls exist only as promo_code (i % 3) plus the null booking_id — the "unmanaged nulls" drawback fires in the silver cell's dropna().
# MAGIC
# MAGIC Verdict: no computation errors in cell 2 — it's a valid, deterministic fixture with 6 planted traps (rows 2–6). Next: the bronze cell?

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
           .withColumn("_record_id", F.sha2(F.to_json(F.struct("*")), 256)))  # content hash for row idempotency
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

# MAGIC %md
# MAGIC ##  bronze analysis
# MAGIC #### michele remarks
# MAGIC the bronze merge is not checking duplicates for _record_id, so if the checkpoint is broken, potentillay you load twice
# MAGIC
# MAGIC #### genie added
# MAGIC  agree with the fix, two sharpenings:
# MAGIC
# MAGIC The missing dropDuplicates(["_record_id"]) before the insert-only MERGE is real — MERGE never dedups its own source. But it doesn't need a broken checkpoint to fire: the fixture's exact duplicate (B-1005 copy) is in one batch, so both identical rows insert on the first load. Verify V1's dup_record_id_rows should already show it (you ran it at 11:13).
# MAGIC
# MAGIC "You load twice" also happens with a healthy checkpoint, twice over: _record_id = sha2(to_json(struct("*"))) is computed after .withColumn("_ingest_ts", current_timestamp()) — so struct("*") includes _ingest_ts, the hash changes every run, and the MERGE never matches. And CHK ends with _{date.today()} — a new checkpoint every day, so the daily job re-reads all files and re-inserts everything with fresh hashes. That pair is the "bronze keeps growing" platform complaint, day in, day out.
# MAGIC
# MAGIC #### Line Problem Impact Fix Conf
# MAGIC 1
# MAGIC struct("*") after adding _ingest_ts
# MAGIC hash is not a content hash
# MAGIC any re-ingest = new _record_id = duplicate rows; daily checkpoint makes it fire every day
# MAGIC hash only the source columns, computed before adding technical columns
# MAGIC High
# MAGIC 2
# MAGIC CHK = …bronze_booking_{date.today()}
# MAGIC fresh checkpoint daily → full folder re-read
# MAGIC bronze grows every scheduled run; wasted compute
# MAGIC fixed checkpoint path, no date suffix
# MAGIC High
# MAGIC 3
# MAGIC no dropDuplicates(["_record_id"]) in the batch
# MAGIC MERGE doesn't dedup its own source
# MAGIC exact duplicate double-inserts on first load (your remark)
# MAGIC dedup in the batch
# MAGIC High
# MAGIC 4
# MAGIC typed read schema: guest_id INT, amount_eur DOUBLE
# MAGIC type coercion at ingestion; malformed values never land in bronze
# MAGIC a bad amount/guest_id becomes a corrupt record — dropped or fails the batch, no quarantine possible; bronze can't keep raw "as it arrived"
# MAGIC all-STRING bronze schema; try_cast at silver
# MAGIC Med
# MAGIC 5
# MAGIC no _source_file column
# MAGIC no file lineage
# MAGIC a malformed row can't be traced to its file; no replay/quarantine by file
# MAGIC .withColumn("_source_file", F.col("_metadata.file_path"))
# MAGIC Med
# MAGIC 6
# MAGIC no cloudFiles.schemaLocation
# MAGIC schema fixed → extra JSON fields silently dropped
# MAGIC silent data loss when the source adds a column
# MAGIC set schemaLocation in the checkpoint area
# MAGIC Med
# MAGIC 7
# MAGIC MERGE … ON t._record_id = s._record_id only
# MAGIC no event_date in the key → no pruning
# MAGIC every batch full-scans bronze; job slower as it grows
# MAGIC add a non-null event_date to the merge key
# MAGIC Med
# MAGIC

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

# MAGIC %md
# MAGIC ## silver analysis 
# MAGIC ### michele initial eye on the code remarks
# MAGIC bronze is bookings_events, from which we create and updates a unique  silver table :
# MAGIC - the silver is created denormalized joining hotels (i would keep it 3BNF for more felaxibility)
# MAGIC
# MAGIC there are few issues 
# MAGIC - idempotency is not fully guaranteed (check on timestamps in local time, null values, quarantine is missing)
# MAGIC
# MAGIC - without _ts check, unicity and ordering should be based on ordered timestamps . here envents placed in out of order (status) or having missing status are ignored
# MAGIC
# MAGIC - do we check data types (timestamps, numbers, nulls ) somewhere ?
# MAGIC
# MAGIC ### genie additional comments 
# MAGIC
# MAGIC - 3NF / denormalized: yes — hotel_name, city frozen into silver at event time; a hotel rename never back-propagates to untouched rows. Normalize in silver, join at gold.
# MAGIC
# MAGIC - Idempotency not guaranteed: yes — the real mechanism is the DELETE branch (row #4 below), not the timestamps themselves.
# MAGIC
# MAGIC - Ordering / local-time ts: yes — and it's worse than local time: event_ts is still a STRING in silver, so ordering is lexicographic.
# MAGIC Data types / quarantine: yes — dropna() is the silent row-killer (#1), not just a missing nicety.
# MAGIC
# MAGIC she added:
# MAGIC
# MAGIC Anything else — ranked, silver cell 6 first, then gold (cell 8) since it feeds the same symptoms:
# MAGIC
# MAGIC #### Line Problem Impact Fix Conf
# MAGIC
# MAGIC 1
# MAGIC .dropna()
# MAGIC drops the row when any column is null — promo_code is null for every i % 3 == 0
# MAGIC ~10 of 30 valid bookings silently vanish → bookings & revenue undercount (finance mismatch)
# MAGIC quarantine only null booking_id; keep other nulls
# MAGIC High
# MAGIC 2
# MAGIC orderBy(F.col("event_ts").desc())
# MAGIC ordering a STRING ts where 'Z' and '+01:00' formats mix — '…09:10+01:00' > '…08:40Z' lexicographically
# MAGIC B-1001: earlier BOOKED (117) beats later MODIFIED (250) → wrong amount; B-1007's CANCELLED never wins → cancellation not applied
# MAGIC cast to TIMESTAMP before the window
# MAGIC High
# MAGIC 3
# MAGIC .join(broadcast(hotels), "hotel_id")
# MAGIC inner join silently drops orphans
# MAGIC B-1040 / H-99 (new hotel) lost from all layers
# MAGIC left join + generic 'UNKNOWN' member or quarantine
# MAGIC High
# MAGIC 4
# MAGIC WHEN MATCHED AND s.status='CANCELLED' THEN DELETE
# MAGIC delete → next re-run is NOT MATCHED → re-INSERT of the cancelled row, oscillating each run
# MAGIC silver not idempotent; the 0.333 rates already in gold's output are this bug made visible
# MAGIC keep the row, filter status != 'CANCELLED' in gold
# MAGIC High
# MAGIC 5
# MAGIC gold: daily.write.mode("append")
# MAGIC append, no MERGE/overwrite
# MAGIC every scheduled run re-appends the same day → gold duplicates, dashboard double-counts
# MAGIC MERGE on (booking_date, hotel_name) or INSERT OVERWRITE
# MAGIC High
# MAGIC 6
# MAGIC gold: F.sum("amount_eur")
# MAGIC no status filter
# MAGIC cancelled rows (when present) enter revenue — violates the "revenue excludes cancelled" requirement
# MAGIC sum(when(status != 'CANCELLED', amount_eur))
# MAGIC High
# MAGIC 7
# MAGIC gold: cancellation_rate avg
# MAGIC silver deletes CANCELLED, so the KPI source is empty by construction
# MAGIC cancellation rate is structurally 0 (nonzero only via bug #4)
# MAGIC same fix as #4
# MAGIC High
# MAGIC 8
# MAGIC event_ts STRING in silver + to_date(event_ts) in gold
# MAGIC mixed offsets near midnight (B-1041, 00:30+01:00) — day attribution depends on the string format
# MAGIC bookings shift a day depending on source timezone
# MAGIC parse to TIMESTAMP in silver; day rule = business decision
# MAGIC Med
# MAGIC 9
# MAGIC amount_eur DOUBLE
# MAGIC money as DOUBLE
# MAGIC rounding drift vs the booking system (finance complaint)
# MAGIC DECIMAL(10,2)
# MAGIC Med
# MAGIC 10
# MAGIC full bronze re-read, no s.ts > t.ts guard
# MAGIC masked today by the full recompute; grows with bronze
# MAGIC cost grows over time (platform complaint)
# MAGIC acceptable at this size — say it, don't build it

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
# MAGIC ### Gold 
# MAGIC #### michele remarks
# MAGIC - cancellation rate is awful, we here only consider final states boolean but we do have more than 2 statuses per booking, so each booking has potentially a final state (modified, cancelled). 
# MAGIC - why not providing a metric view instead? metric will work against self service drills, goruping and filterings
# MAGIC
# MAGIC
# MAGIC #### genie remarks
# MAGIC agreed, with the concrete mechanism:
# MAGIC
# MAGIC - Remark 1 — cancellation rate: gold only sees final state, so it can never answer "how many cancellations happened on day X" — a booking made day 1 and cancelled day 3 either vanishes (silver DELETE, #4) or counts on day 3, never on day 1. If the business defines the rate per cancellation day, one row per booking is the wrong grain and you need an event-day measure. That's a business decision to put in the closing question.
# MAGIC The rate's real defects remain the ones from the silver table: empty numerator by construction (#7/#4 — the 0.333 rows in the output are the oscillation bug, not real cancellations), and no status filter on revenue (#6).
# MAGIC
# MAGIC - Remark 2 — metric view: agree, and it's the repo-canonical answer. Per medallion_skill, production gold is a materialized view and KPIs become UC metric views — one authoritative definition of revenue (with the cancelled-exclusion rule) and cancellation_rate, consumed by AI/BI dashboards and Genie for self-service grouping/filtering. Bonus: as a notebook fallback, CREATE OR REPLACE TABLE AS SELECT also kills the append duplication (#5) in the same stroke.
# MAGIC
# MAGIC
# MAGIC other remarks :
# MAGIC #### Line Problem Impact Fix Conf
# MAGIC 1
# MAGIC booking_date = to_date(event_ts) on the latest event
# MAGIC "Daily bookings" is attributed to wherever the final event landed, not the booking day — a day-29 MODIFIED moves a day-28 booking to day 29; a later cancellation removes it from day 28 entirely
# MAGIC daily bookings drift day by day as events arrive; finance sees bookings "move" between days
# MAGIC carry an explicit booking_day (BOOKED event day) alongside the event day; ask the business which one the KPI means
# MAGIC High
# MAGIC 2
# MAGIC groupBy("booking_date","hotel_name","city")
# MAGIC grain drops hotel_id
# MAGIC self-service filtering by hotel id impossible; two same-name hotels in a city would merge
# MAGIC keep hotel_id as a filterable dimension
# MAGIC Low
# MAGIC 3
# MAGIC gold table with no grain comment
# MAGIC no -- grain: / table COMMENT
# MAGIC next reader guesses the grain (style)
# MAGIC one comment line
# MAGIC Low

# COMMAND ----------

# DBTITLE 1,Verify V1 (bronze)
# MAGIC %sql
# MAGIC -- verify V1 — bronze claims #1–#3: run AFTER the bronze cell, then re-run the bronze cell and run this again
# MAGIC -- healthy: bronze_rows stays flat across runs and dup_record_id_rows = 0
# MAGIC -- with the bugs: rows grow every re-run (hash includes _ingest_ts + daily checkpoint) and the exact duplicate double-inserts
# MAGIC SELECT count(*) AS bronze_rows,
# MAGIC        count_IF(cnt > 1) AS dup_record_id_rows
# MAGIC FROM (SELECT _record_id, count(*) AS cnt
# MAGIC       FROM nov26_experiments.nov26_main.bronze_booking
# MAGIC       GROUP BY _record_id) c;

# COMMAND ----------

# MAGIC %md
# MAGIC ### comments after rerun

# COMMAND ----------

# DBTITLE 1,Verify V2 — cross-layer consistency (after re-runs)
# MAGIC %sql
# MAGIC -- layer: CONSISTENCY after re-runs — bronze → silver → gold (read-only, safe to re-run)
# MAGIC -- duplicates (B1, S1, G1) · missing values (S2, S3, S5, X1) · misplaced orders (S4) · misalignment (G2, G3)
# MAGIC -- expected is recomputed independently from the layer below, never from the layer itself
# MAGIC SELECT test_id, check_name, expected, actual,
# MAGIC        IF(actual == expected, 'PASSED', 'BROKEN') AS result
# MAGIC FROM (
# MAGIC   SELECT 'B1', 'bronze: no duplicate content across re-runs', 0,
# MAGIC          (SELECT count(*) - count(DISTINCT to_json(struct(event_id, booking_id, hotel_id, guest_id, status, amount_eur, promo_code, event_ts)))
# MAGIC           FROM nov26_experiments.nov26_main.bronze_booking)
# MAGIC   UNION ALL
# MAGIC   SELECT 'S1', 'silver: PK unique (booking_id)', 0,
# MAGIC          (SELECT count(*) FROM (SELECT booking_id FROM nov26_experiments.nov26_main.silver_booking
# MAGIC                                 GROUP BY booking_id HAVING count(*) > 1) x)
# MAGIC   UNION ALL
# MAGIC   SELECT 'S2', 'silver: no NULL booking_id', 0,
# MAGIC          (SELECT count(*) FROM nov26_experiments.nov26_main.silver_booking WHERE booking_id IS NULL)
# MAGIC   UNION ALL
# MAGIC   SELECT 'S3', 'silver: every bronze booking landed', 0,
# MAGIC          (SELECT count(*) FROM (SELECT DISTINCT booking_id FROM nov26_experiments.nov26_main.bronze_booking
# MAGIC                                 WHERE booking_id IS NOT NULL) b
# MAGIC           LEFT ANTI JOIN nov26_experiments.nov26_main.silver_booking s ON s.booking_id == b.booking_id)
# MAGIC   UNION ALL
# MAGIC   SELECT 'S4', 'silver: latest version by real ts wins', 0,
# MAGIC          (SELECT count(*) FROM nov26_experiments.nov26_main.silver_booking s
# MAGIC           JOIN (SELECT booking_id, max_by(event_ts, try_to_timestamp(event_ts)) AS latest_ts
# MAGIC                 FROM nov26_experiments.nov26_main.bronze_booking
# MAGIC                 WHERE booking_id IS NOT NULL GROUP BY booking_id) b ON s.booking_id == b.booking_id
# MAGIC           WHERE NOT coalesce(s.event_ts == b.latest_ts, false))
# MAGIC   UNION ALL
# MAGIC   SELECT 'S5', 'silver: orphan-hotel bookings not silently dropped',
# MAGIC          (SELECT count(DISTINCT booking_id) FROM nov26_experiments.nov26_main.bronze_booking b
# MAGIC           LEFT ANTI JOIN nov26_experiments.nov26_main.hotels h ON b.hotel_id == h.hotel_id
# MAGIC           WHERE b.booking_id IS NOT NULL),
# MAGIC          (SELECT count(*) FROM nov26_experiments.nov26_main.silver_booking s
# MAGIC           LEFT ANTI JOIN nov26_experiments.nov26_main.hotels h ON s.hotel_id == h.hotel_id)
# MAGIC   UNION ALL
# MAGIC   SELECT 'X1', 'silver: promo-null bookings preserved',
# MAGIC          (SELECT count(DISTINCT booking_id) FROM nov26_experiments.nov26_main.bronze_booking
# MAGIC           WHERE booking_id IS NOT NULL AND promo_code IS NULL),
# MAGIC          (SELECT count(*) FROM nov26_experiments.nov26_main.silver_booking s
# MAGIC           JOIN (SELECT DISTINCT booking_id FROM nov26_experiments.nov26_main.bronze_booking
# MAGIC                 WHERE promo_code IS NULL AND booking_id IS NOT NULL) b ON s.booking_id == b.booking_id)
# MAGIC   UNION ALL
# MAGIC   SELECT 'G1', 'gold: grain unique (date, hotel)', 0,
# MAGIC          (SELECT count(*) FROM (SELECT booking_date, hotel_name, city FROM nov26_experiments.nov26_main.gold_hotel_daily
# MAGIC                                 GROUP BY booking_date, hotel_name, city HAVING count(*) > 1) x)
# MAGIC   UNION ALL
# MAGIC   SELECT 'G2', 'gold: bookings reconcile with silver',
# MAGIC          (SELECT count(*) FROM nov26_experiments.nov26_main.silver_booking),
# MAGIC          (SELECT sum(bookings) FROM nov26_experiments.nov26_main.gold_hotel_daily)
# MAGIC   UNION ALL
# MAGIC   SELECT 'G3', 'gold: revenue reconciles (excl. cancelled)',
# MAGIC          (SELECT round(sum(CASE WHEN status != 'CANCELLED' THEN amount_eur ELSE 0 END), 2)
# MAGIC           FROM nov26_experiments.nov26_main.silver_booking),
# MAGIC          (SELECT round(sum(revenue_eur), 2) FROM nov26_experiments.nov26_main.gold_hotel_daily)
# MAGIC ) AS t(test_id, check_name, expected, actual)
# MAGIC ORDER BY test_id;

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

# COMMAND ----------

# MAGIC %md
# MAGIC ### business impact top3
# MAGIC ##### finance 
# MAGIC  - no idempotent silver, no ordering (strings and not timestamps) mahy hold duplicates and not recocnised bookings lifecycles. after accidental reruns, data do not converge as seen in our data fixtures
# MAGIC  - timestamps are not even ordered 
# MAGIC  - measures do not reconcile in gold (missing cancellation handling hold to grave errors)
# MAGIC
# MAGIC
# MAGIC
# MAGIC ##### plaftform
# MAGIC  - fix idempotency at any level
# MAGIC  - data model is not flexible enough to enable sound and complete self Bi (silver denormalized, missing dimensions, gold without metrics). silver shpould be addrewssed to gold
# MAGIC  - shape also in terms of semantic metric views instead of monolithic gold 
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC #### bold messages to the client
# MAGIC the backbone of this pipleine is good, some iterations are needed to make it mor roboust, and scalable
# MAGIC
# MAGIC one question: how often are you supposed to look the report? do you need a near real time experience, deep dive on recent orders, or using it once or twice per day is fine? 

# COMMAND ----------

