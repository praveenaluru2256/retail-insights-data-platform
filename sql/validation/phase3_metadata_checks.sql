-- =============================================================
-- phase3_metadata_checks.sql
-- Purpose : Validate the metadata framework (Phase 3)
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- =============================================================

-- 1. Six metadata tables exist: batch_log, error_log, execution_log, notification_log,
--    object_config, object_state
SELECT table_name, comment
FROM retail_insights.information_schema.tables
WHERE table_schema = 'metadata'
ORDER BY table_name;

-- 2. Primary / foreign keys registered (informational constraints)
SELECT tc.table_name, tc.constraint_name, tc.constraint_type
FROM retail_insights.information_schema.table_constraints tc
WHERE tc.table_schema = 'metadata'
ORDER BY tc.table_name, tc.constraint_type;

-- 3. Ten active objects, in load order, each with a state row
--    Expected: suppliers, stores, promotions (10) -> products, customers (20)
--              -> orders, order_items, payments (30) -> returns, inventory (40)
SELECT c.load_order, c.object_id, c.object_name, c.source_format, c.primary_keys,
       c.file_name_regex, c.gold_scd_type, s.last_status
FROM retail_insights.metadata.object_config c
LEFT JOIN retail_insights.metadata.object_state s USING (object_id)
WHERE c.is_active
ORDER BY c.load_order, c.object_id;

-- 4. Every config row has exactly one state row (expect 0 rows)
SELECT c.object_id, c.object_name, count(s.object_id) AS state_rows
FROM retail_insights.metadata.object_config c
LEFT JOIN retail_insights.metadata.object_state s USING (object_id)
GROUP BY c.object_id, c.object_name
HAVING count(s.object_id) <> 1;

-- 5. File-name regex matches valid names and rejects bad ones
--    Expected: customers_20260101.csv -> true, customers_20260231.csv -> true (date checked separately),
--              payment_20260103.csv -> false, orders_20260102.csv -> false (orders expect parquet)
SELECT object_name, candidate, candidate RLIKE file_name_regex AS name_matches
FROM retail_insights.metadata.object_config
CROSS JOIN VALUES ('customers_20260101.csv'), ('customers_20260231.csv'),
                  ('payment_20260103.csv'), ('orders_20260102.csv'), ('orders_20260102.parquet') AS v(candidate)
WHERE startswith(candidate, object_name || '_') OR (object_name = 'payments' AND startswith(candidate, 'payment_'))
ORDER BY object_name, candidate;

-- 6. Operational views used in later phases: latest execution per object and layer
SELECT object_name, layer, status, start_ts, rows_inserted, rows_updated, rows_deleted, rows_rejected
FROM retail_insights.metadata.execution_log
QUALIFY row_number() OVER (PARTITION BY object_id, layer ORDER BY start_ts DESC) = 1
ORDER BY object_name, layer;

-- 7. Columns added after the first release are present (expect 4 rows):
--    object_config.delivery_mode / stage_table / change_ts_columns, execution_log.batch_id
SELECT table_name, column_name, data_type, comment
FROM retail_insights.information_schema.columns
WHERE table_schema = 'metadata'
  AND ((table_name = 'object_config' AND column_name IN ('delivery_mode', 'stage_table', 'change_ts_columns'))
    OR (table_name = 'execution_log' AND column_name = 'batch_id'))
ORDER BY table_name, column_name;

-- 8. batch_log: 5-digit ids, no gaps, one row per run (expect 0 rows)
SELECT batch_id, run_id
FROM (
  SELECT batch_id, run_id,
         row_number() OVER (ORDER BY batch_id)  AS seq,
         count(*)     OVER (PARTITION BY run_id) AS rows_for_run
  FROM retail_insights.metadata.batch_log
)
WHERE batch_id NOT BETWEEN 10001 AND 99999 OR batch_id <> 10000 + seq OR rows_for_run > 1;
