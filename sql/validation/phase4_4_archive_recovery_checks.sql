-- =============================================================
-- phase4_4_archive_recovery_checks.sql
-- Purpose : Validate Phase 4.4 - new deliveries as new batches, archiving, rerun and recovery
-- Where   : Databricks SQL Editor or notebooks/validation/run_sql_file.py
-- Expected values: day 8 (2026-01-08) = batch 10002; recovery drill on day 9 = 10003 + 10004.
-- =============================================================

-- 1. Batches: 5-digit, no gaps, files and rows loaded per batch.
--    Expected: 10001 (65 files, 66,241 rows), 10002 (7 files, 410 rows), then 10003 / 10004 after the drill.
SELECT b.batch_id, b.run_id, b.created_at,
       count(e.execution_id)  AS files_loaded,
       sum(e.rows_inserted)   AS rows_loaded,
       sum(e.rows_deleted)    AS rows_flagged_deleted
FROM retail_insights.metadata.batch_log b
LEFT JOIN retail_insights.metadata.execution_log e
  ON e.batch_id = b.batch_id AND e.layer = 'STAGE' AND e.status = 'SUCCEEDED'
GROUP BY ALL ORDER BY b.batch_id;

-- 2. Day 8 = batch 10002 per table, earlier batch 10001 untouched.
--    Expected 10002: products 6, customers 23, orders 81, order_items 118, payments 51, returns 23,
--    inventory 108 (suppliers / stores / promotions had no day-8 changes -> no 10002 rows).
--    Expected 10001: unchanged (suppliers 43, stores 27, promotions 26, products 337, customers 2171,
--    orders 12621, order_items 28107, payments 12373, returns 1345, inventory 9191).
SELECT tbl, lh_batch_id, count(*) AS row_count, count_if(lh_delete_flag) AS deletes,
       min(lh_row_id) AS first_row_id, max(lh_row_id) AS last_row_id
FROM (
            SELECT 'suppliers'   AS tbl, lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_sap_ariba.suppliers
  UNION ALL SELECT 'stores',      lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_workday.stores
  UNION ALL SELECT 'promotions',  lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_salesforce_mc.promotions
  UNION ALL SELECT 'products',    lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_sap_s4hana.products
  UNION ALL SELECT 'customers',   lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_salesforce.customers
  UNION ALL SELECT 'orders',      lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_oracle_xstore.orders
  UNION ALL SELECT 'order_items', lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_oracle_xstore.order_items
  UNION ALL SELECT 'payments',    lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_adyen.payments
  UNION ALL SELECT 'returns',     lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_oracle_xstore.returns
  UNION ALL SELECT 'inventory',   lh_batch_id, lh_delete_flag, lh_row_id FROM retail_insights.stage_manhattan_wms.inventory
)
GROUP BY ALL ORDER BY tbl, lh_batch_id;

-- 3. lh_row_id stays unique per table across batches (expect 0 rows).
SELECT 'customers' AS tbl, lh_row_id, count(*) AS n FROM retail_insights.stage_salesforce.customers GROUP BY lh_row_id HAVING count(*) > 1
UNION ALL SELECT 'orders', lh_row_id, count(*) FROM retail_insights.stage_oracle_xstore.orders GROUP BY lh_row_id HAVING count(*) > 1
UNION ALL SELECT 'inventory', lh_row_id, count(*) FROM retail_insights.stage_manhattan_wms.inventory GROUP BY lh_row_id HAVING count(*) > 1;

-- 4. Files per landing area. Expected after a clean run: raw/ 0, archive/ = all loaded files (72 after day 8),
--    error/ 5. During the drill the broken file is the only one left in raw/.
SELECT split(replace(path, 'dbfs:/Volumes/retail_insights/landing/raw_files/', ''), '/')[0] AS area,
       count(*) AS files
FROM read_files('/Volumes/retail_insights/landing/raw_files/',
                format => 'binaryFile', recursiveFileLookup => true)
WHERE path NOT LIKE '%/_uploads/%'
GROUP BY ALL ORDER BY area;

-- 5. Every loaded file is in archive/ and nothing loaded is still waiting in raw/ (expect 0 rows).
WITH loaded AS (
  SELECT DISTINCT source_file FROM retail_insights.metadata.execution_log
  WHERE layer = 'STAGE' AND status = 'SUCCEEDED' AND source_file IS NOT NULL
),
landing AS (
  SELECT replace(path, 'dbfs:/Volumes/retail_insights/landing/raw_files/', '') AS rel
  FROM read_files('/Volumes/retail_insights/landing/raw_files/',
                  format => 'binaryFile', recursiveFileLookup => true)
)
SELECT l.source_file, r.rel IS NOT NULL AS still_in_raw, a.rel IS NOT NULL AS in_archive
FROM loaded l
LEFT JOIN landing r ON r.rel = l.source_file
LEFT JOIN landing a ON a.rel = concat('archive/', substr(l.source_file, 5))
WHERE r.rel IS NOT NULL OR a.rel IS NULL;

-- 6. Recovery drill: the broken file failed with retries (attempts 1..3), was logged CRITICAL and notified,
--    then loaded in a later batch (notification severity ERROR, error_log severity WARNING per retry + CRITICAL).
--    Expected: FAILED attempts with batch_id 10003 (or NULL if released),
--    then one SUCCEEDED row with batch_id 10004.
SELECT e.batch_id, e.attempt, e.status, e.rows_inserted, e.start_ts, left(e.message, 100) AS message
FROM retail_insights.metadata.execution_log e
WHERE e.layer = 'STAGE' AND e.source_file LIKE '%load_date=2026-01-09/orders_20260109.parquet'
ORDER BY e.start_ts;

SELECT severity, error_type, error_code, left(error_message, 120) AS error_message, created_at
FROM retail_insights.metadata.error_log
WHERE object_name = 'orders' AND layer = 'STAGE' AND error_type = 'RUNTIME'
ORDER BY created_at DESC
LIMIT 5;

SELECT severity, subject, status, created_at
FROM retail_insights.metadata.notification_log
WHERE subject LIKE '%orders%' AND severity IN ('ERROR', 'CRITICAL')
ORDER BY created_at DESC
LIMIT 3;
