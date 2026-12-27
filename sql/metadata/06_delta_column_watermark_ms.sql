-- =============================================================
-- delta_column + millisecond watermark on an EXISTING workspace (run once, by hand, in the SQL Editor, after
-- 05_rename_object_state_columns.sql). A new workspace does not need this: 01_create_metadata_tables.sql already
-- creates both tables with these columns.
--
-- object_config: watermark_column -> delta_column
-- object_state : watermark_epoch -> watermark, now in epoch MILLISECONDS (UTC), e.g. 1798388994000
--                (existing values x 1000: the source delta columns hold whole seconds); watermark_ts dropped
--                columns now: object_id, object_name, watermark_column, watermark, last_load_date,
--                last_loaded_run_id, last_success_at, consecutive_failures, updated_at
--
-- Column mapping is already on for both tables (scripts 04 and 05). The UPDATE only converts values still in
-- seconds (below 100000000000), so a second run of it changes nothing; the RENAME / DROP statements fail on a
-- second run, which does no harm.
-- =============================================================

-- -------------------------------------------------------------
-- object_config
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.object_config RENAME COLUMN watermark_column TO delta_column;
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN delta_column COMMENT
  'Delta column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE. Stage loads only rows with epoch ms(delta column) > object_state.watermark';

-- -------------------------------------------------------------
-- object_state
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN watermark_epoch TO watermark;

UPDATE retail_insights.metadata.object_state
SET watermark = watermark * 1000, updated_at = current_timestamp()
WHERE watermark > 0 AND watermark < 100000000000;

ALTER TABLE retail_insights.metadata.object_state DROP COLUMNS (watermark_ts);

ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark COMMENT
  'Highest delta column value loaded into stage, in epoch milliseconds (UTC), e.g. 1798388994000; the next load reads only rows above it (0 = load everything)';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_column COMMENT
  'Delta column the watermark was taken from: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (a load stops if object_config.delta_column no longer matches)';

-- -------------------------------------------------------------
-- dq_logs: comment pointed to the old name
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.dq_logs ALTER COLUMN delta_column COMMENT
  'Delta column used for the load (object_config.delta_column)';

-- -------------------------------------------------------------
-- Check: the columns in order, and each watermark = the highest delta value in its stage table (ms)
-- -------------------------------------------------------------
SELECT table_name, ordinal_position, column_name, data_type
FROM retail_insights.information_schema.columns
WHERE table_schema = 'metadata' AND table_name IN ('object_config', 'object_state')
ORDER BY table_name, ordinal_position;

WITH stage_max AS (
  SELECT 'suppliers' AS object_name, max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) AS max_ms FROM retail_insights.stage_sap_ariba.suppliers
  UNION ALL SELECT 'stores', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_workday.stores
  UNION ALL SELECT 'promotions', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_salesforce_mc.promotions
  UNION ALL SELECT 'customers', max(unix_millis(try_cast(SYSTEMMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_salesforce.customers
  UNION ALL SELECT 'products', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_sap_s4hana.products
  UNION ALL SELECT 'orders', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_oracle_xstore.orders
  UNION ALL SELECT 'order_items', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_oracle_xstore.order_items
  UNION ALL SELECT 'payments', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_adyen.payments
  UNION ALL SELECT 'returns', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_oracle_xstore.returns
  UNION ALL SELECT 'inventory', max(unix_millis(try_cast(LASTMODIFIEDDATE AS TIMESTAMP))) FROM retail_insights.stage_manhattan_wms.inventory
)
SELECT c.object_name, c.delta_column, s.watermark_column, s.watermark, timestamp_millis(s.watermark) AS watermark_as_ts,
       m.max_ms AS stage_max_ms, s.watermark = m.max_ms AS matches
FROM retail_insights.metadata.object_config c
JOIN retail_insights.metadata.object_state s USING (object_id)
JOIN stage_max m ON m.object_name = c.object_name
ORDER BY c.object_id;
