-- =============================================================
-- phase4_3_stage_load_checks.sql
-- Purpose : Validate the landing -> stage load (Phase 4.3)
-- Where   : Databricks SQL Editor (serverless), after notebooks/stage/02_load_stage
-- Expected values come from data_generator/_metadata/files.csv (seed 42), excluding the 5 bad files.
-- =============================================================

-- 1. Rows per stage table vs the source files. Expected: every row status = OK (10 rows, 66,241 total).
WITH expected(object_name, exp_rows, exp_deletes) AS (
  VALUES ('suppliers', 43, 0), ('stores', 27, 0), ('promotions', 26, 0), ('products', 337, 2),
         ('customers', 2171, 3), ('orders', 12621, 9), ('order_items', 28107, 20), ('payments', 12373, 9),
         ('returns', 1345, 0), ('inventory', 9191, 0)
),
actual AS (
  SELECT 'suppliers' AS object_name, count(*) AS n, count_if(lh_delete_flag) AS d FROM retail_insights.stage.suppliers
  UNION ALL SELECT 'stores',      count(*), count_if(lh_delete_flag) FROM retail_insights.stage.stores
  UNION ALL SELECT 'promotions',  count(*), count_if(lh_delete_flag) FROM retail_insights.stage.promotions
  UNION ALL SELECT 'products',    count(*), count_if(lh_delete_flag) FROM retail_insights.stage.products
  UNION ALL SELECT 'customers',   count(*), count_if(lh_delete_flag) FROM retail_insights.stage.customers
  UNION ALL SELECT 'orders',      count(*), count_if(lh_delete_flag) FROM retail_insights.stage.orders
  UNION ALL SELECT 'order_items', count(*), count_if(lh_delete_flag) FROM retail_insights.stage.order_items
  UNION ALL SELECT 'payments',    count(*), count_if(lh_delete_flag) FROM retail_insights.stage.payments
  UNION ALL SELECT 'returns',     count(*), count_if(lh_delete_flag) FROM retail_insights.stage.returns
  UNION ALL SELECT 'inventory',   count(*), count_if(lh_delete_flag) FROM retail_insights.stage.inventory
)
SELECT e.object_name, e.exp_rows, a.n AS stage_rows, e.exp_deletes, a.d AS stage_deletes,
       CASE WHEN e.exp_rows = a.n AND e.exp_deletes = a.d THEN 'OK' ELSE 'MISMATCH' END AS status
FROM expected e JOIN actual a USING (object_name)
ORDER BY e.object_name;

-- 2. LH columns are populated and lh_row_id is 1..n with no gaps or duplicates (customers).
--    Expected: one row; rows = max_row_id, distinct_row_ids = rows, all null counts 0, one batch.
SELECT count(*) AS rows, max(lh_row_id) AS max_row_id, count(DISTINCT lh_row_id) AS distinct_row_ids,
       count(DISTINCT lh_batch_id) AS batches,
       count_if(lh_batch_id IS NULL OR lh_source_row_num IS NULL OR lh_source_system IS NULL
                OR lh_source_file_name IS NULL OR lh_delete_flag IS NULL OR lh_delivery_mode IS NULL
                OR lh_loaded_dts IS NULL) AS rows_with_null_lh,
       count_if(lh_src_change_dts IS NULL) AS rows_without_change_dts
FROM retail_insights.stage.customers;

-- 3. Delivery modes and system of record per table (customers: FULL 2,005 + INCREMENTAL 166, SALESFORCE).
SELECT lh_source_file_name, lh_source_system, lh_delivery_mode, count(*) AS row_count
FROM retail_insights.stage.customers
GROUP BY ALL ORDER BY ALL;

-- 4. Execution log: one SUCCEEDED STAGE row per valid file (65), counts add up to 66,241.
SELECT count(*) AS files_loaded, sum(rows_inserted) AS rows_loaded, sum(rows_deleted) AS rows_flagged_deleted,
       count_if(status <> 'SUCCEEDED') AS not_succeeded
FROM retail_insights.metadata.execution_log
WHERE layer = 'STAGE' AND source_file IS NOT NULL
  AND run_id = (SELECT max_by(run_id, start_ts) FROM retail_insights.metadata.execution_log
                WHERE layer = 'STAGE' AND source_file IS NOT NULL);

-- 5. Watermarks advanced (INCREMENTAL max change ts per object).
SELECT c.object_name, s.last_full_load_date, s.last_processed_load_date, s.last_watermark_value, s.last_status
FROM retail_insights.metadata.object_state s
JOIN retail_insights.metadata.object_config c USING (object_id)
ORDER BY c.load_order, c.object_name;

-- 6. Layout check: LH columns first. Expected: 0 rows.
SELECT table_name, column_name, ordinal_position
FROM retail_insights.information_schema.columns
WHERE table_schema = 'stage' AND column_name LIKE 'lh\_%' AND ordinal_position > 8;
