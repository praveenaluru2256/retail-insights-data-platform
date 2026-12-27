-- =============================================================
-- Slim object_config and execution_log on an EXISTING workspace (run once, by hand, in the SQL Editor, after
-- 03_upgrade_metadata_v2.sql). A new workspace does not need this: 01_create_metadata_tables.sql already creates
-- both tables with these columns.
--
-- object_config: object_id, object_name, source_system, source_format, watermark_column, is_active, updated_at,
--                delivery_mode, run_id, layer, last_execution_status
-- execution_log: object_id, object_name, execution_id, run_id, layer, status, start_ts, end_ts,
--                rows_inserted, rows_updated, rows_deleted
--
-- Delta drops columns only with column mapping on (step 1 of each table). The rows, constraints (PK / FK) and
-- the FKs from execution_error / error_notification stay as they are. Not re-runnable (a second run fails on
-- "column not found", which does no harm).
-- =============================================================

-- -------------------------------------------------------------
-- object_config
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.object_config SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5');

ALTER TABLE retail_insights.metadata.object_config DROP COLUMNS (
  source_options, landing_subpath, file_name_regex, primary_keys, cdc_op_column, cdc_delete_value,
  bronze_table, silver_table, gold_table, gold_scd_type, load_order, max_retries, retry_delay_seconds,
  notify_on_failure, notification_recipients, dq_enabled, description, created_at,
  stage_table, change_ts_columns, excluded_columns);

ALTER TABLE retail_insights.metadata.object_config ADD COLUMNS (
  run_id                STRING COMMENT 'Last run that processed the object (job run id)',
  layer                 STRING COMMENT 'Last layer that ran for the object: STAGE | BRONZE | SILVER | GOLD',
  last_execution_status STRING COMMENT 'SUCCESS | FAILED (load crashed) | ERROR (loaded, but a data-quality ERROR rule or a rejected file failed it) | RELOAD (set by hand: the next run empties the stage table and reloads every archived file)'
);

ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN watermark_column SET NOT NULL;
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN delivery_mode SET NOT NULL;
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN watermark_column COMMENT
  'Delta column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE. Stage loads only rows with epoch(delta column) > object_state.last_watermark_epoch';
ALTER TABLE retail_insights.metadata.object_config ALTER COLUMN updated_at COMMENT
  'Last change of this row (config or last execution)';
COMMENT ON TABLE retail_insights.metadata.object_config IS
  'Framework configuration: one row per source object, with its last execution';

-- start the new columns from what object_state already knows (stage is the only layer that has run)
MERGE INTO retail_insights.metadata.object_config AS c
USING retail_insights.metadata.object_state AS s
ON c.object_id = s.object_id AND s.last_run_id IS NOT NULL
WHEN MATCHED THEN UPDATE SET
  c.run_id = s.last_run_id,
  c.layer = 'STAGE',
  c.last_execution_status = CASE s.last_status WHEN 'SUCCEEDED' THEN 'SUCCESS' WHEN 'FAILED' THEN 'FAILED' END;

-- -------------------------------------------------------------
-- execution_log
-- -------------------------------------------------------------
ALTER TABLE retail_insights.metadata.execution_log SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5');

ALTER TABLE retail_insights.metadata.execution_log DROP COLUMNS (
  load_type, load_date, source_file, attempt, duration_seconds, rows_read, rows_rejected,
  watermark_before, watermark_after, message, job_id, task_key, executed_by,
  batch_id, watermark_epoch_before, watermark_epoch_after, rows_filtered);

-- column order: object_id, object_name, execution_id, run_id, layer, status, ...
ALTER TABLE retail_insights.metadata.execution_log ALTER COLUMN object_id FIRST;
ALTER TABLE retail_insights.metadata.execution_log ALTER COLUMN object_name AFTER object_id;
COMMENT ON TABLE retail_insights.metadata.execution_log IS
  'Framework audit: one row per object, layer and execution';

-- -------------------------------------------------------------
-- Check
-- -------------------------------------------------------------
SELECT table_name, ordinal_position, column_name, data_type, is_nullable
FROM retail_insights.information_schema.columns
WHERE table_schema = 'metadata' AND table_name IN ('object_config', 'execution_log')
ORDER BY table_name, ordinal_position;
