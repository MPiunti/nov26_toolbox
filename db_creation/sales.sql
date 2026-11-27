-- ============================================================
-- sales : point-of-sale transaction lines (fact)
-- References: stores (FK store_id -> stores.store_id)
-- Primary key: txn_id (one row per transaction line, as given in the exercise)
-- Create after stores (FK target must exist)
-- ============================================================

CREATE OR REPLACE TABLE nov26_experiments.nov26_main.sales (
  txn_id     BIGINT        NOT NULL COMMENT 'Transaction line identifier issued by the POS system, primary key',
  store_id   INT           NOT NULL COMMENT 'Store where the sale happened; foreign key to stores.store_id',
  product_id INT           NOT NULL COMMENT 'Product (SKU) identifier; no product dimension in scope, so no FK',
  qty        INT           NOT NULL COMMENT 'Units sold on this line (> 0)',
  unit_price DECIMAL(10,2) NOT NULL COMMENT 'Unit selling price in EUR at the time of sale (>= 0)',
  txn_ts     TIMESTAMP     NOT NULL COMMENT 'Transaction timestamp (UTC)',
  -- PK / FK are informational in Unity Catalog (not enforced): integrity is guaranteed by the
  -- loader and verified by test/sales_pk_test.sql. NOT NULL and CHECK constraints ARE enforced.
  CONSTRAINT sales_pk       PRIMARY KEY (txn_id),
  CONSTRAINT sales_store_fk FOREIGN KEY (store_id)
    REFERENCES nov26_experiments.nov26_main.stores (store_id)
)
COMMENT 'POS sales: one row per transaction line, with quantity, unit price and timestamp.';

-- Enforced business rules (Delta rejects any write that violates them)
ALTER TABLE nov26_experiments.nov26_main.sales
  ADD CONSTRAINT sales_qty_positive CHECK (qty > 0);
ALTER TABLE nov26_experiments.nov26_main.sales
  ADD CONSTRAINT sales_unit_price_non_negative CHECK (unit_price >= 0);
