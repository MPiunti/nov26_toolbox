-- ============================================================
-- stores : point-of-sale store master (dimension)
-- Referenced by: sales (FK store_id -> stores.store_id)
-- Primary key: store_id (natural key, business store number)
-- Rebuild order: drop sales first, it holds an FK to this table
-- ============================================================

CREATE SCHEMA IF NOT EXISTS nov26_experiments.nov26_main
COMMENT 'nov26_toolbox project default schema.';

CREATE OR REPLACE TABLE nov26_experiments.nov26_main.stores (
  store_id   INT    NOT NULL COMMENT 'Natural store identifier: business store number (1..N), primary key',
  region     STRING NOT NULL COMMENT 'Commercial region the store belongs to (North, South, East, West, Central)',
  store_name STRING NOT NULL COMMENT 'Store display name',
  -- PK is informational in Unity Catalog (not enforced): uniqueness is guaranteed by the
  -- loader and verified by test/stores_pk_test.sql. NOT NULL above IS enforced.
  CONSTRAINT stores_pk PRIMARY KEY (store_id)
)
COMMENT 'Retail store master: one row per physical point of sale (~500 stores).';
