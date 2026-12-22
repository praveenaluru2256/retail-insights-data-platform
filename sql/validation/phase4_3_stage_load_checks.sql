-- =============================================================
-- phase4_3_stage_load_checks.sql
-- Purpose : Validate the landing -> stage load (Phase 4.3)
-- Where   : Databricks SQL Editor (serverless), after notebooks/stage/02_load_stage
-- Expected values come from data_generator/_metadata/files.csv (seed 42), excluding the 5 bad files.
-- =============================================================

-- 1. Rows per stage table vs the source files. Expected after the first batch (10001): every row
--    status = OK (10 rows, 66,241 total). Later batches append rows, so filter on LH_BATCH_ID = 10001.
WITH expected(object_name, exp_rows, exp_deletes) AS (
  VALUES ('suppliers', 43, 0), ('stores', 27, 0), ('promotions', 26, 0), ('products', 337, 2),
         ('customers', 2171, 3), ('orders', 12621, 9), ('order_items', 28107, 20), ('payments', 12373, 9),
         ('returns', 1345, 0), ('inventory', 9191, 0)
),
actual AS (
  SELECT 'suppliers' AS object_name, count(*) AS n, count_if(LH_DELETE_FLAG) AS d FROM retail_insights.stage_sap_ariba.suppliers
  UNION ALL SELECT 'stores',      count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_workday.stores
  UNION ALL SELECT 'promotions',  count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_salesforce_mc.promotions
  UNION ALL SELECT 'products',    count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_sap_s4hana.products
  UNION ALL SELECT 'customers',   count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_salesforce.customers
  UNION ALL SELECT 'orders',      count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_oracle_xstore.orders
  UNION ALL SELECT 'order_items', count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_oracle_xstore.order_items
  UNION ALL SELECT 'payments',    count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_adyen.payments
  UNION ALL SELECT 'returns',     count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_oracle_xstore.returns
  UNION ALL SELECT 'inventory',   count(*), count_if(LH_DELETE_FLAG) FROM retail_insights.stage_manhattan_wms.inventory
)
SELECT e.object_name, e.exp_rows, a.n AS stage_rows, e.exp_deletes, a.d AS stage_deletes,
       CASE WHEN e.exp_rows = a.n AND e.exp_deletes = a.d THEN 'OK' ELSE 'MISMATCH' END AS status
FROM expected e JOIN actual a USING (object_name)
ORDER BY e.object_name;

-- 2. LH columns are populated and LH_ROW_ID is 1..n with no gaps or duplicates (customers).
--    Expected: one row; rows = max_row_id, distinct_row_ids = rows, all null counts 0;
--    batches = number of batches loaded so far (1 after the first load).
SELECT count(*) AS rows, max(LH_ROW_ID) AS max_row_id, count(DISTINCT LH_ROW_ID) AS distinct_row_ids,
       count(DISTINCT LH_BATCH_ID) AS batches,
       count_if(LH_BATCH_ID IS NULL OR LH_SOURCE_ROW_NUM IS NULL OR LH_SOURCE_SYSTEM IS NULL
                OR LH_SOURCE_FILE_NAME IS NULL OR LH_DELETE_FLAG IS NULL OR LH_DELIVERY_MODE IS NULL
                OR LH_SOURCE_FILE_PATH IS NULL OR LH_LOAD_DATE IS NULL OR LH_LOAD_TYPE IS NULL
                OR LH_LOADED_DTS IS NULL) AS rows_with_null_lh,
       count_if(LH_SRC_CHANGE_DTS IS NULL) AS rows_without_change_dts
FROM retail_insights.stage_salesforce.customers;

-- 3. One delivery mode per table (customers: 2,171 rows, all INCREMENTAL, SALESFORCE).
SELECT LH_SOURCE_FILE_NAME, LH_SOURCE_SYSTEM, LH_DELIVERY_MODE, count(*) AS row_count
FROM retail_insights.stage_salesforce.customers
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
WHERE table_schema LIKE 'stage\\_%' AND lower(column_name) LIKE 'lh\_%' AND ordinal_position > 11;

-- 7. Stage schemas per system of record and the delivery mode of every table.
--    Expected: 8 schemas, 10 tables, one delivery mode each (all INCREMENTAL today).
SELECT c.source_system, c.stage_table, c.delivery_mode
FROM retail_insights.metadata.object_config c
ORDER BY c.stage_table;

SELECT table_schema, collect_list(table_name) AS tables
FROM retail_insights.information_schema.tables
WHERE table_schema LIKE 'stage\\_%'
GROUP BY table_schema ORDER BY table_schema;

-- 8. Every table holds exactly one LH_DELIVERY_MODE. Expected: 0 rows.
SELECT 'customers' AS tbl, count(DISTINCT LH_DELIVERY_MODE) AS modes FROM retail_insights.stage_salesforce.customers HAVING modes > 1
UNION ALL SELECT 'orders', count(DISTINCT LH_DELIVERY_MODE) FROM retail_insights.stage_oracle_xstore.orders HAVING count(DISTINCT LH_DELIVERY_MODE) > 1
UNION ALL SELECT 'inventory', count(DISTINCT LH_DELIVERY_MODE) FROM retail_insights.stage_manhattan_wms.inventory HAVING count(DISTINCT LH_DELIVERY_MODE) > 1;

-- 9. LH_BATCH_ID is a 5-digit batch number from metadata.batch_log (one per run).
--    Expected: every stage table has one batch_id between 10001 and 99999, found in batch_log.
SELECT b.batch_id, b.run_id, b.created_at, count(DISTINCT e.object_id) AS objects_logged
FROM retail_insights.metadata.batch_log b
LEFT JOIN retail_insights.metadata.execution_log e ON e.batch_id = b.batch_id
GROUP BY ALL ORDER BY b.batch_id;

SELECT 'customers' AS tbl, min(c.LH_BATCH_ID) AS LH_BATCH_ID, length(cast(min(c.LH_BATCH_ID) AS STRING)) AS digits,
       count(DISTINCT c.LH_BATCH_ID) AS batches, max(b.run_id) AS run_id
FROM retail_insights.stage_salesforce.customers c
LEFT JOIN retail_insights.metadata.batch_log b ON b.batch_id = c.LH_BATCH_ID;

-- 10. Business column standard in every stage table.
--     Expected (a): 0 rows - no updated_at / cdc_op / cdc_ts left.
SELECT table_schema, table_name, column_name
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%' AND column_name IN ('updated_at', 'cdc_op', 'cdc_ts');

--     Expected (b): 10 rows, every one with position_ok = true (SYSTEMMODIFIEDDATE right before LASTMODIFIEDDATE).
SELECT table_schema, table_name,
       max(CASE WHEN upper(column_name) = 'SYSTEMMODIFIEDDATE' THEN ordinal_position END) AS systemmodifieddate_pos,
       max(CASE WHEN upper(column_name) = 'LASTMODIFIEDDATE'   THEN ordinal_position END) AS lastmodifieddate_pos,
       max(CASE WHEN upper(column_name) = 'SYSTEMMODIFIEDDATE' THEN ordinal_position END) + 1
         = max(CASE WHEN upper(column_name) = 'LASTMODIFIEDDATE' THEN ordinal_position END) AS position_ok
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%'
GROUP BY ALL ORDER BY ALL;

--     Expected (c): values - SYSTEMMODIFIEDDATE = source cdc_ts on change rows, = LASTMODIFIEDDATE on baseline rows.
SELECT customer_id, LH_DELETE_FLAG, LH_SRC_CHANGE_DTS, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE
FROM retail_insights.stage_salesforce.customers
WHERE LH_ROW_ID IN (1, 2, 2006, 2007) OR LH_DELETE_FLAG
ORDER BY LH_ROW_ID;
