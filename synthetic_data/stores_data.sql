-- ============================================================
-- Synthetic data: stores (500 rows). Load BEFORE sales (FK target).
-- Deterministic: hash-based, same output on every run; idempotent (INSERT OVERWRITE).
--   store_id  : 1..500 from range()            -> unique + not null by construction (PK)
--   region    : skewed 30/25/20/15/10 %        -> North is the biggest region
--   store_name: 'Store 001' .. 'Store 500'
-- ============================================================

INSERT OVERWRITE nov26_experiments.nov26_main.stores
SELECT
  store_id,
  CASE
    WHEN r < 30 THEN 'North'
    WHEN r < 55 THEN 'South'
    WHEN r < 75 THEN 'East'
    WHEN r < 90 THEN 'West'
    ELSE 'Central'
  END                                                    AS region,
  concat('Store ', lpad(CAST(store_id AS STRING), 3, '0')) AS store_name
FROM (
  SELECT CAST(id AS INT)                  AS store_id,
         pmod(xxhash64(id, 'region'), 100) AS r          -- pmod: never negative (abs() can overflow under ANSI)
  FROM range(1, 501)
) AS base;
