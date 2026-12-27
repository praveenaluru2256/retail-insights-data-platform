-- =============================================================
-- 01_create_metadata_tables.sql
-- Purpose : Metadata-driven framework metadata tables
-- Schema  : retail_insights.metadata
-- Where   : Databricks SQL Editor (run once; no DDL is run from notebooks or Python code)
-- Safe to re-run: yes (IF NOT EXISTS)
--
-- Tables: object_config, object_state, execution_log, execution_error, error_notification, batch_log, delivery_log,
--         dq_rules, dq_results, dq_logs
--
-- Relationships (informational constraints, enforced by the framework):
--   object_config 1──1 object_state
--   object_config 1──* execution_log 1──* execution_error
--                                    1──* error_notification
--   batch_log     1──* execution_log (batch_id)   - one 5-digit batch per run that loaded new records
--   dq_rules      1──* dq_results (rule_id)       - rules are written by each stage DDL script (sql/stage/...)
--   dq_logs                                       - one summary row per stage table per run
--
-- Columns added after the first release are at the END of their table. To add one to an existing table,
-- add it here and run the matching ALTER TABLE ... ADD COLUMNS yourself:
--   object_config.delivery_mode, stage_table, change_ts_columns   (Phase 4.1)
--   object_config.excluded_columns                               (Phase 4.4)
--   execution_log.batch_id                                        (Phase 4.3)
--   execution_log.watermark_epoch_before/after, rows_filtered     (Phase 4.4c)
--   object_state.last_watermark_epoch                             (Phase 4.4c)
-- =============================================================

CREATE SCHEMA IF NOT EXISTS retail_insights.metadata
  COMMENT 'Metadata framework - config, state, logs';

-- -------------------------------------------------------------
-- 1. object_config: one row per source object; drives every pipeline
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.object_config (
  object_id                 INT            NOT NULL COMMENT 'Surrogate id of the source object',
  object_name               STRING         NOT NULL COMMENT 'Entity name, e.g. customers (matches landing folder and file prefix)',
  source_system             STRING         NOT NULL COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA (-> LH_SOURCE_SYSTEM)',
  source_format             STRING         NOT NULL COMMENT 'csv | json | parquet',
  source_options            MAP<STRING, STRING>     COMMENT 'Reader options, e.g. {header: true}',
  landing_subpath           STRING         NOT NULL COMMENT 'Folder of the system of record under landing_root, e.g. raw/salesforce (files: <object>.<ext>)',
  file_name_regex           STRING         NOT NULL COMMENT 'Expected file name pattern; non-matching files go to error/',
  primary_keys              ARRAY<STRING>  NOT NULL COMMENT 'Business key columns used for MERGE / dedup',
  watermark_column          STRING                  COMMENT 'Delta column per table: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE. Stage loads only rows with epoch(delta column) > object_state.last_watermark_epoch',
  cdc_op_column             STRING                  COMMENT 'CDC operation column in incremental files (I/U/D)',
  cdc_delete_value          STRING                  COMMENT 'Value of cdc_op_column that means delete',
  bronze_table              STRING         NOT NULL COMMENT 'Target Bronze table (schema.table)',
  silver_table              STRING         NOT NULL COMMENT 'Target Silver table (schema.table)',
  gold_table                STRING                  COMMENT 'Main Gold table fed by this object',
  gold_scd_type             STRING                  COMMENT 'SCD1 | SCD2 | FACT | NONE',
  load_order                INT            NOT NULL COMMENT 'Processing order (dimensions before facts)',
  is_active                 BOOLEAN        NOT NULL COMMENT 'Only active objects are processed',
  max_retries               INT            NOT NULL COMMENT 'Retries after the first failed attempt',
  retry_delay_seconds       INT            NOT NULL COMMENT 'Initial wait between retries (doubles each retry)',
  notify_on_failure         BOOLEAN        NOT NULL COMMENT 'Write a notification when a load fails',
  notification_recipients   ARRAY<STRING>           COMMENT 'Who to notify (placeholder; real emails set on the job)',
  dq_enabled                BOOLEAN        NOT NULL COMMENT 'Apply Silver data-quality rules',
  description               STRING                  COMMENT 'Business description',
  created_at                TIMESTAMP      NOT NULL,
  updated_at                TIMESTAMP      NOT NULL,
  delivery_mode             STRING                  COMMENT 'Delivery mode of the stage table: INCREMENTAL (the first delivery is the baseline, later ones CDC changes)',
  stage_table               STRING                  COMMENT 'Target Stage table: stage_<system_of_record>.<object>, e.g. stage_salesforce.customers',
  change_ts_columns         ARRAY<STRING>           COMMENT 'Source columns for LH_SRC_CHANGE_DTS, first non-null wins (e.g. [cdc_ts, updated_at])',
  excluded_columns          ARRAY<STRING>           COMMENT 'Source columns never loaded into stage (and so never into bronze / silver / gold), e.g. [loyalty_tier]',
  CONSTRAINT pk_object_config PRIMARY KEY (object_id)
)
COMMENT 'Framework configuration: one row per source object';

-- -------------------------------------------------------------
-- 2. object_state: current watermark / progress per object (1 row per object)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.object_state (
  object_id                 INT            NOT NULL COMMENT 'FK to object_config',
  last_processed_load_date  DATE                    COMMENT 'Most recent load_date folder fully processed (file watermark)',
  last_watermark_value      TIMESTAMP               COMMENT 'Max watermark_column value loaded (record watermark)',
  last_load_type            STRING                  COMMENT 'incremental (the only delivery type)',
  last_run_id               STRING                  COMMENT 'Run that last changed this row',
  last_status               STRING         NOT NULL COMMENT 'NEVER_RUN | SUCCEEDED | FAILED',
  last_success_at           TIMESTAMP,
  consecutive_failures      INT            NOT NULL COMMENT 'Reset to 0 on success',
  updated_at                TIMESTAMP      NOT NULL,
  last_watermark_epoch      BIGINT                  COMMENT 'Max delta column (object_config.watermark_column) loaded into stage, as epoch seconds (UTC); the next load reads only rows above it',
  last_watermark_column     STRING                  COMMENT 'Delta column last_watermark_epoch was taken from: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (a load stops if object_config.watermark_column no longer matches)',
  CONSTRAINT pk_object_state PRIMARY KEY (object_id),
  CONSTRAINT fk_object_state_config FOREIGN KEY (object_id)
    REFERENCES retail_insights.metadata.object_config (object_id)
)
COMMENT 'Framework state: watermarks and last run outcome per object';

-- -------------------------------------------------------------
-- 3. execution_log: one row per object, per layer, per attempt
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.execution_log (
  execution_id              STRING         NOT NULL COMMENT 'UUID of this execution (one attempt of one object in one layer)',
  run_id                    STRING         NOT NULL COMMENT 'Workflow / notebook run id shared by all objects in the run',
  object_id                 INT            NOT NULL COMMENT 'FK to object_config',
  object_name               STRING         NOT NULL,
  layer                     STRING         NOT NULL COMMENT 'STAGE | BRONZE | SILVER | GOLD',
  load_type                 STRING                  COMMENT 'incremental (the only delivery type)',
  load_date                 DATE                    COMMENT 'load_date folder of the file being processed',
  source_file               STRING                  COMMENT 'File processed (Stage, path under the landing volume) or source table (Bronze/Silver/Gold)',
  attempt                   INT            NOT NULL COMMENT '1 = first try; >1 = retry',
  status                    STRING         NOT NULL COMMENT 'RUNNING | SUCCEEDED | FAILED | SKIPPED',
  start_ts                  TIMESTAMP      NOT NULL,
  end_ts                    TIMESTAMP,
  duration_seconds          DOUBLE,
  rows_read                 BIGINT,
  rows_inserted             BIGINT,
  rows_updated              BIGINT,
  rows_deleted              BIGINT                  COMMENT 'Stage: rows the source flagged as deleted (LH_DELETE_FLAG)',
  rows_rejected             BIGINT,
  watermark_before          TIMESTAMP,
  watermark_after           TIMESTAMP,
  message                   STRING                  COMMENT 'Skip reason or error summary',
  job_id                    STRING,
  task_key                  STRING,
  executed_by               STRING,
  batch_id                  INT                     COMMENT '5-digit batch number of the run (metadata.batch_log, = LH_BATCH_ID); NULL when nothing was loaded',
  watermark_epoch_before    BIGINT                  COMMENT 'Stage: watermark (epoch seconds) the file was filtered with',
  watermark_epoch_after     BIGINT                  COMMENT 'Stage: watermark (epoch seconds) after the file = max delta column loaded',
  rows_filtered             BIGINT                  COMMENT 'Stage: rows of the file not loaded because their delta column <= watermark',
  CONSTRAINT pk_execution_log PRIMARY KEY (execution_id),
  CONSTRAINT fk_execution_log_config FOREIGN KEY (object_id)
    REFERENCES retail_insights.metadata.object_config (object_id)
)
CLUSTER BY (run_id, object_id)
COMMENT 'Framework audit: one row per object, layer and attempt';

-- -------------------------------------------------------------
-- 4. execution_error: file-level, data-quality and runtime errors (one row per error)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.execution_error (
  error_id                  STRING         NOT NULL COMMENT 'UUID',
  execution_id              STRING                  COMMENT 'FK to execution_log (null if raised outside an execution)',
  run_id                    STRING         NOT NULL,
  object_id                 INT                     COMMENT 'FK to object_config',
  object_name               STRING,
  layer                     STRING                  COMMENT 'STAGE | BRONZE | SILVER | GOLD | FRAMEWORK',
  error_type                STRING         NOT NULL COMMENT 'FILE_VALIDATION | DATA_QUALITY | RUNTIME',
  error_code                STRING                  COMMENT 'e.g. FILE_HEADER_MATCH, DQ_RELATIONSHIPS, ValueError',
  error_message             STRING         NOT NULL,
  source_file               STRING,
  record_key                STRING                  COMMENT 'DQ errors: the dq_rules.rule_id that failed',
  record_payload            STRING                  COMMENT 'DQ errors: up to 5 failing values (dq_results.failed_sample)',
  severity                  STRING         NOT NULL COMMENT 'WARNING | ERROR | CRITICAL',
  created_at                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_execution_error PRIMARY KEY (error_id),
  CONSTRAINT fk_execution_error_execution FOREIGN KEY (execution_id)
    REFERENCES retail_insights.metadata.execution_log (execution_id)
)
CLUSTER BY (run_id, object_id)
COMMENT 'Framework errors: file validation, data quality and runtime failures';

-- -------------------------------------------------------------
-- 5. error_notification: one row per failure alert (the job's on-failure email delivers it)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.error_notification (
  notification_id           STRING         NOT NULL COMMENT 'UUID',
  run_id                    STRING         NOT NULL,
  execution_id              STRING                  COMMENT 'FK to execution_log',
  object_id                 INT                     COMMENT 'FK to object_config',
  channel                   STRING         NOT NULL COMMENT 'LOG | EMAIL | WEBHOOK',
  severity                  STRING         NOT NULL COMMENT 'INFO | WARNING | ERROR',
  recipients                ARRAY<STRING>,
  subject                   STRING         NOT NULL,
  message                   STRING         NOT NULL,
  status                    STRING         NOT NULL COMMENT 'LOGGED (recorded; the job on-failure email sends it) | SENT | FAILED',
  created_at                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_error_notification PRIMARY KEY (notification_id),
  CONSTRAINT fk_error_notification_execution FOREIGN KEY (execution_id)
    REFERENCES retail_insights.metadata.execution_log (execution_id)
)
COMMENT 'Framework notifications raised for failures, rejections and run summaries';

-- -------------------------------------------------------------
-- 6. batch_log: one 5-digit batch id per run that loaded new records (10001, 10002, ...) = LH_BATCH_ID
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.batch_log (
  batch_id                  INT            NOT NULL COMMENT '5-digit batch number (10001, 10002, ...), one per run that loaded new records; = LH_BATCH_ID',
  run_id                    STRING         NOT NULL COMMENT 'Workflow / notebook run id the batch belongs to (= execution_log.run_id)',
  job_id                    STRING                  COMMENT 'Databricks job id, NULL for interactive runs',
  task_key                  STRING                  COMMENT 'Databricks task key, NULL for interactive runs',
  executed_by               STRING                  COMMENT 'User or service principal that started the run',
  created_at                TIMESTAMP      NOT NULL COMMENT 'When the batch id was allocated',
  CONSTRAINT pk_batch_log PRIMARY KEY (batch_id)
)
COMMENT 'One row per run that loaded new records: maps the run id to its 5-digit batch id (LH_BATCH_ID)';

-- -------------------------------------------------------------
-- 7. delivery_log: one row per simulated source delivery (notebooks/landing/put_delivery_s3)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.delivery_log (
  day                       INT            NOT NULL COMMENT 'Generator day (0 = baseline 2025-12-31)',
  delivery_date             DATE           NOT NULL COMMENT 'Business date of the delivery',
  files                     INT                     COMMENT 'Files written to raw/ (S3 and landing volume)',
  `rows`                    BIGINT                  COMMENT 'Rows in those files',
  s3_keys                   ARRAY<STRING>           COMMENT 'Uploaded keys (raw/<system>/<object>.<ext>)',
  delivered_at              TIMESTAMP      NOT NULL
)
COMMENT 'Simulated source deliveries written to S3 and the landing volume by put_delivery_s3 (one row per day)';

-- -------------------------------------------------------------
-- 8. dq_rules: data-quality rules, one row per check of one stage table
--    Written by the MERGE block at the end of each stage DDL script (sql/stage/<schema>/<table>.sql),
--    which is the full rule set of that table. Checked by tests/schema and tests/validation.
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.dq_rules (
  rule_id                   STRING         NOT NULL COMMENT 'Unique rule name: <object>.<rule_type>[.<column>], e.g. stores.not_null.STORE_ID',
  object_name               STRING         NOT NULL COMMENT 'Source object (= object_config.object_name), e.g. stores',
  target_table              STRING         NOT NULL COMMENT 'Stage table the rule checks, e.g. retail_insights.stage_workday.stores',
  rule_group                STRING         NOT NULL COMMENT 'HEADER (file, before load) | COLUMN | ROW | TABLE | RECONCILIATION',
  rule_type                 STRING         NOT NULL COMMENT 'file_name_pattern | not_empty | header_match | header_order | not_null | unique | accepted_values | relationships | expression | row_count | row_count_change | freshness | source_to_stage | stage_to_source | sum_match | total_records',
  column_name               STRING                  COMMENT 'Column(s) checked; comma-separated for a composite key (unique)',
  accepted_values           ARRAY<STRING>           COMMENT 'accepted_values: the allowed values (case-sensitive)',
  ref_table                 STRING                  COMMENT 'relationships: parent table, e.g. retail_insights.stage_workday.stores',
  ref_column                STRING                  COMMENT 'relationships: parent column, e.g. STORE_ID',
  expression                STRING                  COMMENT 'expression: SQL condition every row must meet; file_name_pattern: regex of the file name',
  threshold                 DOUBLE                  COMMENT 'row_count: minimum rows | row_count_change: max change vs 7-run average (0.8 = 80%) | freshness: max hours | sum_match: tolerance',
  severity                  STRING         NOT NULL COMMENT 'ERROR = fails the stage task (rows stay loaded) | WARN = logged only',
  is_active                 BOOLEAN        NOT NULL COMMENT 'false = rule is skipped (set by hand; the MERGE does not change it)',
  description               STRING                  COMMENT 'What the rule checks, in plain words',
  created_at                TIMESTAMP      NOT NULL,
  updated_at                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_dq_rules PRIMARY KEY (rule_id)
)
COMMENT 'Data-quality rules per stage table (written by the stage DDL scripts)';

-- -------------------------------------------------------------
-- 9. dq_results: one row per rule, per checked file or run (written by the stage notebooks)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.dq_results (
  result_id                 STRING         NOT NULL COMMENT 'UUID of this result',
  run_id                    STRING         NOT NULL COMMENT 'Workflow / notebook run id (= execution_log.run_id)',
  batch_id                  INT                     COMMENT '5-digit batch the checked rows belong to (null: nothing was loaded)',
  rule_id                   STRING         NOT NULL COMMENT 'FK to dq_rules',
  object_name               STRING         NOT NULL,
  target_table              STRING         NOT NULL,
  rule_group                STRING         NOT NULL COMMENT 'HEADER | COLUMN | ROW | TABLE | RECONCILIATION',
  rule_type                 STRING         NOT NULL,
  column_name               STRING,
  severity                  STRING         NOT NULL COMMENT 'ERROR | WARN',
  status                    STRING         NOT NULL COMMENT 'PASSED | FAILED | SKIPPED',
  checked_count             BIGINT                  COMMENT 'Rows (or files) checked',
  failed_count              BIGINT                  COMMENT 'Rows (or keys / files) that broke the rule',
  expected_value            STRING                  COMMENT 'What the rule expects, e.g. source rows = 81',
  actual_value              STRING                  COMMENT 'What was found, e.g. stage rows = 81',
  failed_sample             STRING                  COMMENT 'Up to 5 failing values, for a quick look',
  source_file               STRING                  COMMENT 'File checked (raw/... before load, archive/... after load); null for run-level checks',
  message                   STRING                  COMMENT 'Result in plain words',
  task_key                  STRING                  COMMENT 'Job task that ran the check',
  checked_at                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_dq_results PRIMARY KEY (result_id),
  CONSTRAINT fk_dq_results_rule FOREIGN KEY (rule_id) REFERENCES retail_insights.metadata.dq_rules (rule_id)
)
COMMENT 'Data-quality and reconciliation results of the stage loads';

-- -------------------------------------------------------------
-- 10. dq_logs: one summary row per stage table per run (written by the stage notebook; details in dq_results)
-- -------------------------------------------------------------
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
