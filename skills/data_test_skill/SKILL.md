---
name: data_test_skill
description: Structured data tests on the real tables, one layer at a time (raw JSON, bronze, silver, gold) — "check silver against duplicates / malformed records", "test bronze", "validate gold". One SQL cell of checks, each returning PASSED or BROKEN. Takes priority over michele_pref for test requests.
---

# Data Test Skill

Checks that each layer is **resilient** to the known problems: duplicates, late events, null or missing keys, orphan foreign keys, closing events without an opening event, malformed values.

**The user asks for one layer at a time.** Answer with **one `%sql` cell** for that layer, on screen in **≤ 45 seconds**. Max 10 checks per cell.

## Before writing (always)

* **Test only layers that exist now.** If the layer isn't built yet, say so in one line and stop. Never write tests "as a spec" against assumed table names.
* **Use the real names:** read the notebook cells that create the layer and the layer below (tables, columns, keys, the generic `UNKNOWN` member).
* **Dry-run, then hand over.** Test cells are read-only by construction, so run the cell once in your own session. On error, fix the same cell (`-- fix:`) and run it again. Hand it over only when it runs; if you couldn't run it, write `-- not run` at the top.

## Output shape (always)

Every check is one row: `test_id, check_name, expected, actual, result`. All checks of the layer are `UNION ALL`-ed, so one run shows the whole layer.

```sql
-- layer: SILVER — <silver table>
SELECT test_id, check_name, expected, actual,
       IF(actual == expected, 'PASSED', 'BROKEN') AS result   -- NULL on either side → BROKEN
FROM (
  SELECT 'S1', 'PK unique', 0,
         (SELECT count(*) FROM (SELECT <pk> FROM <silver> GROUP BY <pk> HAVING count(*) > 1) x)
  UNION ALL
  SELECT 'S2', 'no NULL PK', 0,
         (SELECT count(*) FROM <silver> WHERE <pk> IS NULL)
  -- ... one SELECT per check
) AS t(test_id, check_name, expected, actual)   -- column list names every branch: no alias needed inside
ORDER BY test_id;
```

Rules:

* **Always name the columns with the alias list** `AS t(test_id, check_name, expected, actual)`. Never rely on aliases in the first `UNION` branch.
* **Every derived table in a subquery gets an alias** (`) x`).

* **Simple and readable:** scalar subqueries, `GROUP BY ... HAVING`, `LEFT ANTI JOIN`, `max_by`. One idea per check; the `check_name` says what is protected.
* **Expected is never hardcoded from the output.** It's `0`, a count recomputed **independently from the layer below**, or a count from the fixture manifest.
* **Read-only.** Tests never modify the tables (the replay test's baseline table is the only exception).
* **Null-safe anti-joins:** use `LEFT ANTI JOIN`, never `NOT IN (subquery)` (one NULL makes `NOT IN` return nothing).
* **Equality is `==`**, never `<=>`. `==` returns NULL when a side is NULL, so wrap comparisons that can meet NULLs: `NOT coalesce(a == b, false)`.
* Use the real table, key, sequence and event names of the session. Test mode may read the notebook cells that define them.
* After a `BROKEN`, and only when asked ("show me S4"): one drill-down query listing the offending rows, `LIMIT 20`.

## Placeholders

| Placeholder | Meaning | Drill 4 example |
|---|---|---|
| `<raw_path>` | JSON folder in the Volume | `/Volumes/.../raw/ride_events` |
| `<pk>` | silver business key | `ride_id, event_type` |
| `<entity>` | entity the events belong to | `ride_id` |
| `<seq>` | ordering column (source sequence, else event ts) | `device_seq` |
| `<open>` / `<close>` | opening / closing event types | `RIDE_START` / `RIDE_END` |
| `<fk>` → `<dim>.<dim_pk>` | foreign key and dimension | `station_id` → `silver_stations.station_id` |
| `<cols>` | business columns (no technical `_` columns) | `event_id, ride_id, ... device_seq` |

## ANSI SQL (serverless runs with ANSI mode on)

Overflows, bad casts and divisions by zero **raise errors** instead of returning NULL.

* **Never sum hashes as `BIGINT`:** `sum(CAST(xxhash64(...) AS DECIMAL(38,0)))`.
* Raw strings: `try_to_timestamp`, `try_cast`, `try_divide`, never plain `CAST` / `/`.
* Counts are `BIGINT`; compare money as `DECIMAL`, never `DOUBLE`.
* Don't suggest `spark.sql.ansi.enabled = false`: fix the query.

## Fixture manifest (only when the user asks)

Only on request, write what the generator injected, with exact counts (the generator is deterministic, so it knows them). Without a manifest, "fixture" in the tables below means the count recomputed from the generator's rule, or `> 0`.

```sql
CREATE OR REPLACE TABLE <schema>.test_fixture AS SELECT * FROM VALUES
  ('exact_duplicate',      1, 'gateway retry, same event twice'),
  ('resend_new_id',        1, 'same content, new event_id'),
  ('late_older_version',   2, 'lower seq arrives later, must not win'),
  ('null_key',             1, 'NULL in a key column'),
  ('orphan_fk',            1, 'station not in the dimension'),
  ('close_without_open',   1, 'RIDE_END with no RIDE_START'),
  ('out_of_order_arrival', 8, 'close arrives before open')
AS t(issue, expected_count, note);
```

Standard issue names: `exact_duplicate`, `resend_new_id`, `conflicting_version`, `late_older_version`, `null_key`, `orphan_fk`, `close_without_open`, `out_of_order_arrival`, `delete_then_late_update`, `malformed_value`. Add an issue → add one row here and one check in the layer that must handle it.

## RAW checks (JSON in the Volume) — is the test data dirty as intended?

Read with `read_files('<raw_path>', format => 'json')`. These test the **test data**: a clean fixture proves nothing.

| id | check | actual | expected |
|---|---|---|---|
| R1 | rows parsed | `count(*)` | `> 0` → write as `IF(count(*) > 0, 1, 0)` vs `1` |
| R2 | exact duplicates present | `count(*) - count(DISTINCT to_json(struct(<cols>)))` | fixture `exact_duplicate` |
| R3 | null keys present | rows with a NULL in `<pk>` | fixture `null_key` |
| R4 | malformed timestamps | `count_if(try_to_timestamp(event_ts) IS NULL AND event_ts IS NOT NULL)` | fixture `malformed_value` (or 0) |
| R5 | closes without open present | distinct `<entity>` with `<close>` and no `<open>` (`LEFT ANTI JOIN`) | fixture `close_without_open` |

Fixture lookup: `(SELECT expected_count FROM <schema>.test_fixture WHERE issue == 'null_key')`.

## RAW → BRONZE checks — append-only, complete, idempotent by content

| id | check | actual | expected |
|---|---|---|---|
| B1 | nothing lost | bronze `count(*)` | distinct raw content `count(DISTINCT to_json(struct(<cols>)))` (to_json: NULL columns are safe) |
| B2 | no exact duplicate content | `count(*)` of groups by `to_json(struct(<cols>))` `HAVING count(*) > 1` | 0 |
| B3 | dirty rows kept (bronze doesn't clean) | bronze rows with NULL `<pk>` | same count from raw |
| B4 | re-sends kept (different id = different record) | bronze rows − distinct content without the id column | same count from raw |
| B5 | lineage filled | rows with NULL `_source_file` or `_ingest_ts` | 0 |
| B6 | replay adds nothing | see **Replay test** | baseline |

## BRONZE → SILVER checks — one correct latest state per key

| id | check | actual | expected |
|---|---|---|---|
| S1 | PK unique | groups by `<pk>` `HAVING count(*) > 1` | 0 |
| S2 | no NULL PK | rows with NULL in `<pk>` | 0 |
| S3 | every valid key landed (silver or quarantine) | distinct non-null `<pk>` in bronze `LEFT ANTI JOIN` silver, then `LEFT ANTI JOIN` quarantine | 0 |
| S4 | latest version wins (late events) | silver rows whose `<seq>` ≠ `max(<seq>)` per `<pk>` in bronze | 0 |
| S5 | deletes applied, no resurrection | keys whose latest bronze op (`max_by(op, <seq>)`) is `'D'` and still in the current view | 0 |
| S6 | null-key rows quarantined, not dropped | quarantine rows with reason `null_key` | bronze rows with NULL `<pk>` |
| S7 | FK orphans | silver rows with `<fk>` not in `<dim>` (`LEFT ANTI JOIN`) | 0, or the fixture `orphan_fk` count when the policy keeps them for gold's `Unknown` |
| S8 | closes without open kept (not lost) | distinct `<entity>` with `<close>` and no `<open>` in silver | same count from bronze |
| S9 | domain / malformed values | rows with event type outside the list, negative amounts, unparseable ts | 0 |
| S10 | replay adds nothing | see **Replay test** | baseline |

S4 in SQL (the most important silver check):

```sql
SELECT 'S4', 'latest version wins (late events)', 0,
       (SELECT count(*)
        FROM <silver> s
        JOIN (SELECT <pk>, max(<seq>) AS max_seq
              FROM <bronze> WHERE <pk> IS NOT NULL GROUP BY <pk>) b USING (<pk>)
        WHERE NOT coalesce(s.<seq> == b.max_seq, false))   -- a NULL seq counts as wrong, not as passing
```

## SILVER → GOLD checks — grain, reconciliation, edge cases followed through

| id | check | actual | expected |
|---|---|---|---|
| G1 | grain unique | groups by the gold grain `HAVING count(*) > 1` | 0 |
| G2 | every entity reaches gold | `count(*)` in gold | distinct `<entity>` in silver (current view) |
| G3 | money reconciles | `sum(net)` in gold | the same sum recomputed from silver (payments − refunds), `DECIMAL` |
| G4 | no NULL dimension / time bucket | rows with NULL city, hour or other group-by column | 0 (orphans go to `Unknown`) |
| G5 | close-without-open followed through | those entities with NULL hour, or with a non-NULL duration | 0 |
| G6 | sane values | negative durations, durations over a business max | 0 |
| G7 | freshness | latest event time in gold | latest event time in silver |

**Every fixture issue needs at least one gold check.** An edge case handled in silver but broken in the final number is still a wrong number.

## Replay test (bronze and silver idempotency)

Two cells around a re-run of the ingestion cell (same files; optionally after deleting the checkpoint, to simulate a lost one):

```sql
-- before the replay: baseline
CREATE OR REPLACE TABLE <schema>._test_baseline AS
SELECT '<table>' AS tbl, count(*) AS n,
       sum(CAST(xxhash64(to_json(struct(<cols>))) AS DECIMAL(38,0))) AS checksum   -- ANSI: BIGINT sum overflows
FROM <table>;
```

```sql
-- after the replay
WITH now AS (
  SELECT count(*) AS n,
         sum(CAST(xxhash64(to_json(struct(<cols>))) AS DECIMAL(38,0))) AS checksum
  FROM <table>
)
SELECT 'B6' AS test_id, 'replay adds nothing' AS check_name,
       struct(b.n, b.checksum) AS expected, struct(now.n, now.checksum) AS actual,
       IF(b.n == now.n AND b.checksum == now.checksum, 'PASSED', 'BROKEN') AS result
FROM <schema>._test_baseline b CROSS JOIN now
WHERE b.tbl == '<table>';
```

## Saying it in the interview

One line per BROKEN, in the review format: **check → what broke → customer impact → fix**. Example: "*S4 is BROKEN: 2 keys keep an older version, so a late event overwrote newer data and the dashboard shows stale plans. The MERGE is missing the `s.seq > t.seq` guard.*"
