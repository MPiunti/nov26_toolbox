-- ============================================================
-- Synthetic data: sales (~1M rows). Load AFTER stores.
-- Deterministic: hash-based, same output on every run; idempotent (INSERT OVERWRITE).
--
-- Constraint guarantees (by construction):
--   txn_id     : from range(), so unique + not null (PK)
--   store_id   : 1 + floor(500 * u^2) with u in [0,1), so always in 1..500,
--                and the inner join with stores also guarantees no orphan FK
--   qty        : 1..5 (CHECK qty > 0)
--   unit_price : 1.99..99.98, fixed per product (CHECK unit_price >= 0)
--
-- Realism / skew (so analysis queries have something to find):
--   * hot stores    : u^2 makes low store_ids much busier (≈ top 10% of stores ≈ 30% of lines)
--   * hot products  : u^3 over 2,000 SKUs gives a long tail
--   * small baskets : qty mostly 1
--   * opening hours : 08:00-20:59 only, 92 days from 2026-08-01 to 2026-10-31
--   * incident      : POS outage in region 'East' on 2026-09-15, 10:00-16:00 UTC, so no sales there
-- ============================================================

INSERT OVERWRITE nov26_experiments.nov26_main.sales
SELECT
  g.txn_id,
  g.store_id,
  g.product_id,
  g.qty,
  CAST(1.99 + pmod(xxhash64(g.product_id, 'price'), 9800) / 100 AS DECIMAL(10,2)) AS unit_price,
  g.txn_ts
FROM (
  SELECT
    id                                                                                   AS txn_id,
    CAST(1 + floor(500  * pow(pmod(xxhash64(id, 'store'),   1000000) / 1000000.0, 2)) AS INT) AS store_id,
    CAST(1 + floor(2000 * pow(pmod(xxhash64(id, 'product'), 1000000) / 1000000.0, 3)) AS INT) AS product_id,
    CAST(1 + floor(5    * pow(pmod(xxhash64(id, 'qty'),     1000000) / 1000000.0, 3)) AS INT) AS qty,
    timestampadd(
      SECOND,
      CAST(  pmod(xxhash64(id, 'day'),  92) * 86400        -- day offset in the 92-day window
           + (8 + pmod(xxhash64(id, 'hour'), 13)) * 3600   -- opening hours 08..20
           + pmod(xxhash64(id, 'sec'), 3600)               -- minute + second
           AS INT),
      TIMESTAMP '2026-08-01 00:00:00'
    )                                                                                    AS txn_ts
  FROM range(1, 1000001)
) AS g
JOIN nov26_experiments.nov26_main.stores AS s
  ON g.store_id = s.store_id
WHERE NOT (    s.region = 'East'
           AND g.txn_ts >= TIMESTAMP '2026-09-15 10:00:00'
           AND g.txn_ts <  TIMESTAMP '2026-09-15 16:00:00');
