---
name: medallion_skill
description: Ingestion story for raw files / events (JSON in a Volume, Kafka) → bronze → silver → gold, one layer at a time with a stop-and-ask. Read with michele_pref whenever an exercise starts from raw files or event streams instead of tables.
---

# Medallion Skill: raw files / events → gold

`michele_pref` rules still apply: code only, step-by-step cells, `==` for equality, the user runs every cell.

Build **one layer at a time**. After each layer, stop and ask one line: *"Bronze ready. Proceed with silver?"*, then *"Proceed with gold?"*.

* **Event scenarios have no input fact table.** The raw files are the facts. Step 1 creates only the dimensions; the fact table first appears in silver. Say this in one DDL comment.

1. **Source.** Files in a **Volume**, read with Auto Loader. Checkpoint and schema location in a Volume subfolder (`/Volumes/<cat>/<sch>/<vol>/_chk/<table>`). Explicit schema. Alternative when asked: Kafka / Event Hubs, where `(topic, partition, offset)` is the record id. Auto Loader can't read `/Workspace/...`. Use `trigger(availableNow=True)`.
2. **Bronze: append-only, idempotent by content.** Store every record as it arrived (duplicates, late events and deletes included), plus `_record_id`, `_ingest_ts` and `_source_file`. Use `foreachBatch` with an **insert-only `MERGE`** on `event_date` + `_record_id`, after `dropDuplicates(["_record_id"])` in the batch. A replay or a lost checkpoint can't create duplicates. Never use `txnAppId`/`txnVersion` for this: batch ids restart after a checkpoint loss. **Bronze has no PK.**
3. **Silver: ordered, idempotent `MERGE`.** Stream from the bronze table with `foreachBatch`:
   * dedup per key within the batch by sequence;
   * guarded update `s.<seq> > t.<seq>`;
   * soft deletes, current view `WHERE NOT is_deleted`;
   * `NOT NULL` / `CHECK` constraints (enforced); PK and FK informational;
   * failing rows go to quarantine.
4. **Gold: from silver only (current view).** Name the grain, keep the filterable dimensions, and left join the dimensions with `coalesce(..., 'Unknown')`. Production target: **materialized view**, incremental only on serverless with row tracking on the source. Notebook fallback: `CREATE OR REPLACE TABLE ... AS SELECT` (an idempotent full recompute). Business definitions (revenue on created vs paid, cancellations, timezone, ties) go in the closing question, not hardcoded.
5. **Production note, to say, not build:** the same silver rules are AUTO CDC in a Lakeflow pipeline, which runs only as a pipeline update, not in a notebook cell. KPIs become UC metric views, with AI/BI and Genie on top.

```python
# bronze: append-only, idempotent by content
def append_bronze(batch_df, batch_id):
    # grain: one row per raw record (exact duplicates collapse)
    src = (batch_df
        .withColumn("_record_id", F.sha2(F.to_json(F.struct(*SOURCE_COLS)), 256))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("event_date", F.coalesce(F.to_date(F.expr("try_to_timestamp(event_ts)")),
                                             F.lit("1970-01-01").cast("date")))  # never NULL: NULL == NULL never matches, so a replay would re-insert
        .drop("_metadata")
        .dropDuplicates(["_record_id"]))                 # MERGE doesn't dedup its own source
    (DeltaTable.forName(spark, BRONZE).alias("t")
        .merge(src.alias("s"), "t.event_date == s.event_date AND t._record_id == s._record_id")  # perf: prunes by date
        .whenNotMatchedInsertAll()                        # insert-only
        .execute())

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHK}/schema")
    .schema(SCHEMA)                                       # explicit schema, no inference on raw JSON
    .load(RAW)
    .select("*", "_metadata")                             # hidden column: select it, or foreachBatch can't see it
    .writeStream
    .foreachBatch(append_bronze)
    .option("checkpointLocation", f"{CHK}/checkpoint")
    .trigger(availableNow=True)
    .start()
    .awaitTermination())
```
