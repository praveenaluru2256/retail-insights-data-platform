-- =============================================================
-- Meaningful object_config / object_state columns on an EXISTING workspace (run once, by hand, in the SQL Editor,
-- after 04_slim_object_config_execution_log.sql). A new workspace does not need this:
-- 01_create_metadata_tables.sql already creates both tables with these columns.
--
-- object_config: run_id -> last_run_id, layer -> last_layer (they describe the last execution, like
--                last_execution_status)
-- object_state : object_id, object_name, watermark_column, watermark_epoch, watermark_ts, last_load_date,
--                last_loaded_run_id, last_success_at, consecutive_failures, updated_at
--   renamed  last_watermark_column -> watermark_column, last_watermark_epoch -> watermark_epoch,
--            last_watermark_value -> watermark_ts, last_processed_load_date -> last_load_date,
--            last_run_id -> last_loaded_run_id
--   dropped  last_load_type (always 'incremental' = object_config.delivery_mode),
--            last_status (the outcome is object_config.last_execution_status)
--   added    object_name (readability)
--   filled   watermark_epoch / watermark_column for objects whose last load predates the epoch watermark
--            (suppliers, promotions): from watermark_ts, which holds the same moment
--
-- Rows, PK / FK constraints and data stay as they are. Not re-runnable (a second run fails on
-- "column not found", which does no harm).
-- =============================================================

-- -------------------------------------------------------------
-- object_config (column mapping is already on, from script 04)
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.object_config RENAME COLUMN run_id TO last_run_id;
ALTER TABLE retail_insights.metadata.object_config RENAME COLUMN layer TO last_layer;
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN last_run_id COMMENT
  'Job run id of the last execution of the object (any layer)';
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN last_layer COMMENT
  'Layer of the last execution: STAGE | BRONZE | SILVER | GOLD';
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN last_execution_status COMMENT
  'Outcome of the last execution: SUCCESS | FAILED (load crashed) | ERROR (loaded, but a data-quality ERROR rule or a rejected file failed it) | RELOAD (set by hand: the next run empties the stage table and reloads every archived file)';
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN watermark_column COMMENT
  'Delta column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE. Stage loads only rows with epoch(delta column) > object_state.watermark_epoch';

-- -------------------------------------------------------------
-- object_state
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.object_state SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5');

ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN last_watermark_column TO watermark_column;
ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN last_watermark_epoch TO watermark_epoch;
ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN last_watermark_value TO watermark_ts;
ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN last_processed_load_date TO last_load_date;
ALTER TABLE retail_insights.metadata.object_state RENAME COLUMN last_run_id TO last_loaded_run_id;

ALTER TABLE retail_insights.metadata.object_state DROP COLUMNS (last_load_type, last_status);

ALTER TABLE retail_insights.metadata.object_state ADD COLUMNS (
  object_name STRING COMMENT 'Entity name (= object_config.object_name), for readability' AFTER object_id);

MERGE INTO retail_insights.metadata.object_state AS s
USING retail_insights.metadata.object_config AS c
ON s.object_id = c.object_id
WHEN MATCHED THEN UPDATE SET
  s.object_name      = c.object_name,
  s.watermark_column = coalesce(s.watermark_column, CASE WHEN s.watermark_ts IS NOT NULL THEN c.watermark_column END),
  s.watermark_epoch  = coalesce(s.watermark_epoch, unix_timestamp(s.watermark_ts)),
  s.updated_at       = current_timestamp();

ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN object_name SET NOT NULL;

-- column order: id, name, watermark, progress
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_column AFTER object_name;
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_epoch AFTER watermark_column;
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_ts AFTER watermark_epoch;
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN last_load_date AFTER watermark_ts;
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN last_loaded_run_id AFTER last_load_date;

ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_column COMMENT
  'Delta column the watermark was taken from: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (a load stops if object_config.watermark_column no longer matches)';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_epoch COMMENT
  'Highest delta column value loaded into stage, as epoch seconds (UTC); the next load reads only rows above it (0 = load everything)';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN watermark_ts COMMENT
  'watermark_epoch as a timestamp (UTC), for reading';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN last_load_date COMMENT
  'Processing date of the last delivery loaded (its archive/<system>/YYYY/MM/DD folder)';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN last_loaded_run_id COMMENT
  'Job run id of the last successful load (runs with no new files leave it unchanged)';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN last_success_at COMMENT
  'When the last successful load finished';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN consecutive_failures COMMENT
  'Failed loads in a row since the last success (reset to 0 on success)';
ALTER TABLE retail_insights.metadata.object_state ALTER COLUMN updated_at COMMENT
  'Last change of this row';
COMMENT ON TABLE retail_insights.metadata.object_state IS
  'Framework state: the stage watermark and load progress per object';

-- -------------------------------------------------------------
-- Stage tables: LH_SOURCE_FILE_PATH comment pointed to execution_log.source_file (dropped in script 04)
-- -------------------------------------------------------------
ALTER TABLE retail_insights.stage_adyen.payments ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_manhattan_wms.inventory ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_oracle_xstore.order_items ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_oracle_xstore.orders ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_oracle_xstore.returns ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_salesforce.customers ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_salesforce_mc.promotions ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_sap_ariba.suppliers ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_sap_s4hana.products ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';
ALTER TABLE retail_insights.stage_workday.stores ALTER COLUMN LH_SOURCE_FILE_PATH COMMENT
  'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)';

-- -------------------------------------------------------------
-- Check: the columns in order, and every object has a watermark
-- -------------------------------------------------------------
SELECT table_name, ordinal_position, column_name, data_type, is_nullable
FROM retail_insights.information_schema.columns
WHERE table_schema = 'metadata' AND table_name IN ('object_config', 'object_state')
ORDER BY table_name, ordinal_position;
