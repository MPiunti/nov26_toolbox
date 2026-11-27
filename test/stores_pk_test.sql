-- Unit test: stores primary key integrity
-- Verifies uniqueness and NOT NULL of the natural primary key store_id.
-- Expected result: PASS on every row.

SELECT 'stores.pk_unique'   AS test_name,
       CASE WHEN count(*) = count(DISTINCT store_id)
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM nov26_experiments.nov26_main.stores
UNION ALL
SELECT 'stores.pk_not_null' AS test_name,
       CASE WHEN count(*) = count(store_id)
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM nov26_experiments.nov26_main.stores;
