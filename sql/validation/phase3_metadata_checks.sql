-- =============================================================
-- phase3_metadata_checks.sql
-- Purpose : Validate the metadata framework (Phase 3)
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- =============================================================

-- 1. Five metadata tables exist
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
