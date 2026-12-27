-- =============================================================
-- Upgrade an EXISTING metadata schema to the current layout (run once, by hand, in the SQL Editor).
-- A new workspace does not need this: 01_create_metadata_tables.sql already creates the new layout.
--
--   1. error_log        -> execution_error      (same columns; constraints renamed)
--   2. notification_log -> error_notification   (same columns; constraints renamed)
--   3. object_state     + last_watermark_column (which delta column last_watermark_epoch came from)
--   4. dq_logs          new: one data-quality summary row per stage table per run
--
-- Run the statements in order. Steps 1-3 are not re-runnable (a second run fails on "already exists" /
-- "not found", which does no harm). Step 4 is.
-- =============================================================

-- 1. error_log -> execution_error
ALTER TABLE retail_insights.metadata.error_log RENAME TO retail_insights.metadata.execution_error;
ALTER TABLE retail_insights.metadata.execution_error DROP CONSTRAINT IF EXISTS fk_error_log_execution;
ALTER TABLE retail_insights.metadata.execution_error DROP CONSTRAINT IF EXISTS pk_error_log;
ALTER TABLE retail_insights.metadata.execution_error ADD CONSTRAINT pk_execution_error PRIMARY KEY (error_id);
ALTER TABLE retail_insights.metadata.execution_error ADD CONSTRAINT fk_execution_error_execution
  FOREIGN KEY (execution_id) REFERENCES retail_insights.metadata.execution_log (execution_id);
COMMENT ON TABLE retail_insights.metadata.execution_error IS
  'Framework errors: file validation, data quality and runtime failures (one row per error)';

-- 2. notification_log -> error_notification
ALTER TABLE retail_insights.metadata.notification_log RENAME TO retail_insights.metadata.error_notification;
ALTER TABLE retail_insights.metadata.error_notification DROP CONSTRAINT IF EXISTS fk_notification_log_execution;
ALTER TABLE retail_insights.metadata.error_notification DROP CONSTRAINT IF EXISTS pk_notification_log;
ALTER TABLE retail_insights.metadata.error_notification ADD CONSTRAINT pk_error_notification PRIMARY KEY (notification_id);
ALTER TABLE retail_insights.metadata.error_notification ADD CONSTRAINT fk_error_notification_execution
  FOREIGN KEY (execution_id) REFERENCES retail_insights.metadata.execution_log (execution_id);
COMMENT ON TABLE retail_insights.metadata.error_notification IS
  'Failure alerts, one row per failed task (the job on-failure email delivers them)';

-- 3. object_state.last_watermark_column (every table loaded so far used LASTMODIFIEDDATE)
ALTER TABLE retail_insights.metadata.object_state ADD COLUMNS (
  last_watermark_column STRING COMMENT 'Delta column last_watermark_epoch was taken from: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (a load stops if object_config.watermark_column no longer matches)'
);
UPDATE retail_insights.metadata.object_state
SET last_watermark_column = 'LASTMODIFIEDDATE'
WHERE last_watermark_epoch IS NOT NULL AND last_watermark_column IS NULL;

-- 4. dq_logs (same statement as table 10 in 01_create_metadata_tables.sql)
CREATE TABLE IF NOT EXISTS retail_insights.metadata.dq_logs (
  dq_log_id                 STRING         NOT NULL COMMENT 'UUID of this summary',
  run_id                    STRING         NOT NULL COMMENT 'Workflow / notebook run id (= execution_log.run_id)',
  batch_id                  INT                     COMMENT '5-digit batch loaded in this run (null: nothing loaded)',
  object_name               STRING         NOT NULL,
  target_table              STRING         NOT NULL,
  delta_column              STRING                  COMMENT 'Delta column used for the load (object_config.watermark_column)',
  files_checked             INT                     COMMENT 'Source files checked in this run',
  rows_loaded               BIGINT                  COMMENT 'Rows inserted into stage in this run',
  rules_checked             INT                     COMMENT 'Results written to dq_results in this run',
  passed                    INT,
  failed_error              INT                     COMMENT 'Failed ERROR rules (the task fails)',
  failed_warn               INT                     COMMENT 'Failed WARN rules (logged only)',
  skipped                   INT,
  dq_status                 STRING         NOT NULL COMMENT 'PASSED | PASSED_WITH_WARNINGS | FAILED',
  message                   STRING                  COMMENT 'Failed rules in plain words, or why the table stopped',
  task_key                  STRING                  COMMENT 'Job task that ran the checks',
  started_at                TIMESTAMP      NOT NULL,
  ended_at                  TIMESTAMP      NOT NULL,
  CONSTRAINT pk_dq_logs PRIMARY KEY (dq_log_id)
)
COMMENT 'Data-quality summary: one row per stage table per run';

-- Check
SELECT table_name, comment FROM retail_insights.information_schema.tables
WHERE table_schema = 'metadata' ORDER BY table_name;
