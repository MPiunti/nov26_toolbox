-- Unit test: sales key integrity
-- Verifies uniqueness and NOT NULL of the primary key txn_id, that no FK value is
-- orphaned (store_id not present in stores), and the business rules on qty / unit_price.
-- Expected result: PASS on every row.

SELECT 'sales.pk_unique'      AS test_name,
       CASE WHEN count(*) = count(DISTINCT txn_id)
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM nov26_experiments.nov26_main.sales
UNION ALL
SELECT 'sales.pk_not_null'    AS test_name,
       CASE WHEN count(*) = count(txn_id)
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM nov26_experiments.nov26_main.sales
UNION ALL
SELECT 'sales.fk_no_orphans'  AS test_name,
       CASE WHEN count(*) = 0
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM nov26_experiments.nov26_main.sales sa
LEFT JOIN nov26_experiments.nov26_main.stores st ON sa.store_id = st.store_id
WHERE st.store_id IS NULL
UNION ALL
SELECT 'sales.business_rules' AS test_name,
       CASE WHEN count_if(qty <= 0 OR unit_price < 0) = 0
            THEN 'PASS' ELSE 'FAIL' END AS result
FROM nov26_experiments.nov26_main.sales;
