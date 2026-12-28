-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- 01_create_metadata_tables.sql
-- Purpose : Metadata-driven framework metadata tables
-- Schema  : retail_insights.metadata
-- Where   : Databricks SQL Editor (run once; no DDL is run from notebooks or Python code)
-- Safe to re-run: yes (IF NOT EXISTS)
--
-- Tables: object_config, object_state, execution_log, execution_error, error_notification, batch_log, delivery_log,
--         dq_rules, dq_results, dq_logs, silver_quarantine
--
-- Relationships (informational constraints, enforced by the framework):
--   object_config 1──1 object_state   (both one row per object and layer: STAGE, BRONZE, SILVER, GOLD)
--   object_config 1──* execution_log 1──* execution_error
--                                    1──* error_notification
--   batch_log                                     - one 5-digit batch per run that loaded new records (= LH_BATCH_ID)
--   dq_rules      1──* dq_results (rule_id)       - rules are written by each stage / bronze DDL script
--   dq_logs                                       - one summary row per stage / bronze / silver / gold table per run
--   silver_quarantine                             - silver rows that failed validation and wait to be retried
-- =============================================================

-- The metadata schema is created by sql/setup/01_create_catalog_schemas.sql (run that first).
--
-- UPPER CASE metadata: every column name is UPPER CASE, and names / codes are stored in UPPER CASE (PAYMENTS,
-- RETAIL_INSIGHTS.STAGE_ADYEN.PAYMENTS, NOT_NULL, task keys, layers, statuses). File paths, emails, messages,
-- payloads, SQL expressions and accepted values keep their case (src/retail_insights/framework/naming.py).
-- An existing workspace with lower case tables: run sql/metadata/upgrade/2026_12_28_upper_case_1_backup.sql first.
--
-- Concurrent writers: the tasks of one job run in parallel and each updates its own row of object_config
-- (last_execution_status) and object_state (watermark) at the same moment. Both tables use liquid clustering and
-- deletion vectors, which turns on Delta row-level concurrency: updates of different rows never conflict. The
-- framework also retries a Delta concurrent-write conflict (src/retail_insights/framework/retry.py).

-- -------------------------------------------------------------
-- 1. object_config: one row per source object and layer (what the layer loads, from where, into which table)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.object_config (
  OBJECT_ID                 INT            NOT NULL COMMENT 'Surrogate id of the source object (the same in every layer)',
  OBJECT_NAME               STRING         NOT NULL COMMENT 'Entity name in UPPER CASE, e.g. CUSTOMERS (the code uses the lower case name as file prefix and table name)',
  LAYER                     STRING         NOT NULL COMMENT 'Layer this row configures: STAGE | BRONZE | SILVER | GOLD',
  SOURCE_SYSTEM             STRING         NOT NULL COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA (-> LH_SOURCE_SYSTEM, <layer>_<system> schema, raw/<system>/ folder)',
  SOURCE_FORMAT             STRING         NOT NULL COMMENT 'What the layer reads: csv | json | parquet (STAGE: the delivered files) | delta (BRONZE / SILVER / GOLD: tables)',
  SOURCE_LOCATION           STRING         NOT NULL COMMENT 'Where the layer reads from: STAGE = landing folder raw/<system>, BRONZE = the stage table, SILVER = the bronze table, GOLD = the main silver table',
  TARGET_TABLE              STRING         NOT NULL COMMENT 'Table the layer writes, e.g. retail_insights.stage_salesforce.customers / retail_insights.bronze_salesforce.customers',
  BUSINESS_KEY              STRING         NOT NULL COMMENT 'Business key column(s), comma-separated (bronze MERGE key, uniqueness checks), e.g. CUSTOMER_ID or STORE_ID,PRODUCT_ID',
  SCD_TYPE                  INT                     COMMENT 'SILVER and GOLD dimensions: 1 = latest value only (update in place), 2 = full history (new version per change); NULL for STAGE / BRONZE / facts',
  DELTA_COLUMN              STRING         NOT NULL COMMENT 'Column the incremental load compares with object_state.watermark: STAGE = SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (epoch ms); BRONZE = stage LH_LOADED_DTS (epoch ms); GOLD = LH_BATCH_ID of silver (its batch id); SILVER = _commit_version (bronze Delta commit version, Change Data Feed)',
  IS_ACTIVE                 BOOLEAN        NOT NULL COMMENT 'Only active rows are processed',
  UPDATED_AT                TIMESTAMP      NOT NULL COMMENT 'Last change of this row (config or last execution)',
  DELIVERY_MODE             STRING         NOT NULL COMMENT 'INCREMENTAL (the first delivery is the baseline, later ones the changes)',
  LAST_RUN_ID               STRING                  COMMENT 'Job run id of the last execution of this object in this layer',
  LAST_EXECUTION_STATUS     STRING                  COMMENT 'Outcome of the last execution in this layer: SUCCESS | FAILED (load crashed) | ERROR (loaded, but a data-quality ERROR rule or a rejected file failed it) | RELOAD (set by hand: the next run of this layer empties its table and loads it again from scratch)',
  CONSTRAINT pk_object_config PRIMARY KEY (OBJECT_ID, LAYER)
)
CLUSTER BY (LAYER, OBJECT_ID)
COMMENT 'Framework configuration: one row per source object and layer, with the last execution of that layer'
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');

-- -------------------------------------------------------------
-- 2. object_state: where each object's load has got to, per layer (its watermark)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.object_state (
  OBJECT_ID                 INT            NOT NULL COMMENT 'FK to object_config',
  OBJECT_NAME               STRING         NOT NULL COMMENT 'Entity name (= object_config.object_name), for readability',
  LAYER                     STRING         NOT NULL COMMENT 'Layer the watermark belongs to: STAGE | BRONZE | SILVER | GOLD',
  DELTA_COLUMN              STRING                  COMMENT 'Column the watermark was taken from (STAGE: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE, BRONZE: stage LH_LOADED_DTS); a load stops if object_config.delta_column no longer matches',
  WATERMARK                 BIGINT                  COMMENT 'Highest delta column value loaded into the layer (STAGE: epoch milliseconds UTC, e.g. 1798388994000; BRONZE: epoch milliseconds UTC of the stage LH_LOADED_DTS of the last stage batch merged, e.g. 1798471200123; SILVER: the last bronze commit version read from its Change Data Feed); the next load reads only rows above it (0 = load everything)',
  LAST_LOAD_DATE            DATE                    COMMENT 'Date (America/Chicago) of the last successful load: STAGE = processing date of the delivery (its archive/<system>/YYYY/MM/DD folder); BRONZE / SILVER / GOLD = the day the layer last loaded',
  LAST_LOADED_RUN_ID        STRING                  COMMENT 'Job run id of the last successful load (runs with no new files leave it unchanged)',
  LAST_SUCCESS_AT           TIMESTAMP               COMMENT 'When the last successful load finished',
  CONSECUTIVE_FAILURES      INT            NOT NULL COMMENT 'Failed loads in a row since the last success (reset to 0 on success)',
  UPDATED_AT                TIMESTAMP      NOT NULL COMMENT 'Last change of this row',
  CONSTRAINT pk_object_state PRIMARY KEY (OBJECT_ID, LAYER),
  CONSTRAINT fk_object_state_config FOREIGN KEY (OBJECT_ID, LAYER)
    REFERENCES retail_insights.metadata.object_config (OBJECT_ID, LAYER)
)
CLUSTER BY (LAYER, OBJECT_ID)
COMMENT 'Framework state: watermark and load progress per object and layer'
TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');

-- -------------------------------------------------------------
-- 3. execution_log: one row per object, per layer, per execution (stage: per file)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.execution_log (
  OBJECT_ID                 INT            NOT NULL COMMENT 'FK to object_config',
  OBJECT_NAME               STRING         NOT NULL,
  EXECUTION_ID              STRING         NOT NULL COMMENT 'UUID of this execution (stage: one file of one object)',
  RUN_ID                    STRING         NOT NULL COMMENT 'Workflow / notebook run id shared by all objects in the run',
  LAYER                     STRING         NOT NULL COMMENT 'STAGE | BRONZE | SILVER | GOLD',
  STATUS                    STRING         NOT NULL COMMENT 'RUNNING | SUCCEEDED | FAILED | SKIPPED',
  START_TS                  TIMESTAMP      NOT NULL,
  END_TS                    TIMESTAMP,
  ROWS_INSERTED             BIGINT,
  ROWS_UPDATED              BIGINT,
  ROWS_DELETED              BIGINT                  COMMENT 'Stage: rows the source flagged as deleted (LH_DELETE_FLAG)',
  CONSTRAINT pk_execution_log PRIMARY KEY (EXECUTION_ID),
  CONSTRAINT fk_execution_log_config FOREIGN KEY (OBJECT_ID, LAYER)
    REFERENCES retail_insights.metadata.object_config (OBJECT_ID, LAYER)
)
CLUSTER BY (RUN_ID, OBJECT_ID)
COMMENT 'Framework audit: one row per object, layer and execution';

-- -------------------------------------------------------------
-- 4. execution_error: file-level, data-quality and runtime errors (one row per error)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.execution_error (
  ERROR_ID                  STRING         NOT NULL COMMENT 'UUID',
  EXECUTION_ID              STRING                  COMMENT 'FK to execution_log (null if raised outside an execution)',
  RUN_ID                    STRING         NOT NULL,
  OBJECT_ID                 INT                     COMMENT 'FK to object_config',
  OBJECT_NAME               STRING,
  LAYER                     STRING                  COMMENT 'STAGE | BRONZE | SILVER | GOLD | FRAMEWORK',
  ERROR_TYPE                STRING         NOT NULL COMMENT 'FILE_VALIDATION | DATA_QUALITY | RUNTIME',
  ERROR_CODE                STRING                  COMMENT 'e.g. FILE_HEADER_MATCH, DQ_RELATIONSHIPS, ValueError',
  ERROR_MESSAGE             STRING         NOT NULL,
  SOURCE_FILE               STRING,
  RECORD_KEY                STRING                  COMMENT 'DQ errors: the dq_rules.rule_id that failed',
  RECORD_PAYLOAD            STRING                  COMMENT 'DQ errors: up to 5 failing values (dq_results.failed_sample)',
  SEVERITY                  STRING         NOT NULL COMMENT 'WARNING | ERROR | CRITICAL',
  CREATED_AT                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_execution_error PRIMARY KEY (ERROR_ID),
  CONSTRAINT fk_execution_error_execution FOREIGN KEY (EXECUTION_ID)
    REFERENCES retail_insights.metadata.execution_log (EXECUTION_ID)
)
CLUSTER BY (RUN_ID, OBJECT_ID)
COMMENT 'Framework errors: file validation, data quality and runtime failures';

-- -------------------------------------------------------------
-- 5. error_notification: one row per failure alert (the job's on-failure email delivers it)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.error_notification (
  NOTIFICATION_ID           STRING         NOT NULL COMMENT 'UUID',
  RUN_ID                    STRING         NOT NULL,
  EXECUTION_ID              STRING                  COMMENT 'FK to execution_log',
  OBJECT_ID                 INT                     COMMENT 'FK to object_config',
  CHANNEL                   STRING         NOT NULL COMMENT 'LOG | EMAIL | WEBHOOK',
  SEVERITY                  STRING         NOT NULL COMMENT 'INFO | WARNING | ERROR',
  RECIPIENTS                ARRAY<STRING>,
  SUBJECT                   STRING         NOT NULL,
  MESSAGE                   STRING         NOT NULL,
  STATUS                    STRING         NOT NULL COMMENT 'LOGGED (recorded; the job on-failure email sends it) | SENT | FAILED',
  CREATED_AT                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_error_notification PRIMARY KEY (NOTIFICATION_ID),
  CONSTRAINT fk_error_notification_execution FOREIGN KEY (EXECUTION_ID)
    REFERENCES retail_insights.metadata.execution_log (EXECUTION_ID)
)
COMMENT 'Framework notifications raised for failures, rejections and run summaries';

-- -------------------------------------------------------------
-- 6. batch_log: one 5-digit batch id per run that loaded new records (10001, 10002, ...) = LH_BATCH_ID
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.batch_log (
  BATCH_ID                  INT            NOT NULL COMMENT '5-digit batch number (10001, 10002, ...), one per run that loaded new records; = LH_BATCH_ID',
  RUN_ID                    STRING         NOT NULL COMMENT 'Workflow / notebook run id the batch belongs to (= execution_log.run_id)',
  JOB_ID                    STRING                  COMMENT 'Databricks job id, NULL for interactive runs',
  TASK_KEY                  STRING                  COMMENT 'Databricks task key, NULL for interactive runs',
  EXECUTED_BY               STRING                  COMMENT 'User or service principal that started the run',
  CREATED_AT                TIMESTAMP      NOT NULL COMMENT 'When the batch id was allocated',
  CONSTRAINT pk_batch_log PRIMARY KEY (BATCH_ID)
)
COMMENT 'One row per run that loaded new records: maps the run id to its 5-digit batch id (LH_BATCH_ID)';

-- -------------------------------------------------------------
-- 7. delivery_log: one row per simulated source delivery (notebooks/landing/put_delivery_s3)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.delivery_log (
  DAY                       INT            NOT NULL COMMENT 'Generator day (0 = baseline 2025-12-31)',
  DELIVERY_DATE             DATE           NOT NULL COMMENT 'Business date of the delivery',
  FILES                     INT                     COMMENT 'Files written to raw/ (S3 and landing volume)',
  `ROWS`                    BIGINT                  COMMENT 'Rows in those files',
  S3_KEYS                   ARRAY<STRING>           COMMENT 'Uploaded keys (raw/<system>/<object>.<ext>)',
  DELIVERED_AT              TIMESTAMP      NOT NULL
)
COMMENT 'Simulated source deliveries written to S3 and the landing volume by put_delivery_s3 (one row per day)';

-- -------------------------------------------------------------
-- 8. dq_rules: data-quality rules, one row per check of one table (any layer)
--    Written by the MERGE block at the end of each stage / bronze DDL script (sql/stage/<schema>/<table>.sql,
--    sql/bronze/<table>.sql),
--    which is the full rule set of that table. Checked by tests/schema and tests/validation.
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.dq_rules (
  RULE_ID                   STRING         NOT NULL COMMENT 'Unique rule name: [bronze.]<object>.<rule_type>[.<column>], e.g. stores.not_null.STORE_ID, bronze.stores.unique.STORE_ID',
  OBJECT_NAME               STRING         NOT NULL COMMENT 'Source object (= object_config.object_name), e.g. stores',
  TARGET_TABLE              STRING         NOT NULL COMMENT 'Table the rule checks, e.g. retail_insights.stage_workday.stores or retail_insights.bronze.stores',
  RULE_GROUP                STRING         NOT NULL COMMENT 'HEADER (file, before load) | COLUMN | ROW | TABLE | RECONCILIATION',
  RULE_TYPE                 STRING         NOT NULL COMMENT 'file_name_pattern | not_empty | header_match | header_order | not_null | unique | accepted_values | relationships | expression | row_count | row_count_change | freshness | source_to_stage | stage_to_source | sum_match | total_records | stage_to_bronze | latest_version | soft_deletes',
  COLUMN_NAME               STRING                  COMMENT 'Column(s) checked; comma-separated for a composite key (unique)',
  ACCEPTED_VALUES           ARRAY<STRING>           COMMENT 'accepted_values: the allowed values (case-sensitive)',
  REF_TABLE                 STRING                  COMMENT 'relationships: parent table, e.g. retail_insights.stage_workday.stores',
  REF_COLUMN                STRING                  COMMENT 'relationships: parent column, e.g. STORE_ID',
  EXPRESSION                STRING                  COMMENT 'expression: SQL condition every row must meet; file_name_pattern: regex of the file name',
  THRESHOLD                 DOUBLE                  COMMENT 'row_count: minimum rows | row_count_change: max change vs 7-run average (0.8 = 80%) | freshness: max hours | sum_match: tolerance',
  SEVERITY                  STRING         NOT NULL COMMENT 'ERROR = fails the stage task (rows stay loaded) | WARN = logged only',
  IS_ACTIVE                 BOOLEAN        NOT NULL COMMENT 'false = rule is skipped (set by hand; the MERGE does not change it)',
  DESCRIPTION               STRING                  COMMENT 'What the rule checks, in plain words',
  CREATED_AT                TIMESTAMP      NOT NULL,
  UPDATED_AT                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_dq_rules PRIMARY KEY (RULE_ID)
)
COMMENT 'Data-quality rules per table of every layer (written by the stage, bronze, silver and gold DDL scripts)';

-- -------------------------------------------------------------
-- 9. dq_results: one row per rule, per checked file or run (written by the stage, bronze, silver and gold notebooks)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.dq_results (
  RESULT_ID                 STRING         NOT NULL COMMENT 'UUID of this result',
  RUN_ID                    STRING         NOT NULL COMMENT 'Workflow / notebook run id (= execution_log.run_id)',
  BATCH_ID                  INT                     COMMENT '5-digit batch the checked rows belong to (null: nothing was loaded)',
  RULE_ID                   STRING         NOT NULL COMMENT 'FK to dq_rules',
  OBJECT_NAME               STRING         NOT NULL,
  TARGET_TABLE              STRING         NOT NULL,
  RULE_GROUP                STRING         NOT NULL COMMENT 'HEADER | COLUMN | ROW | TABLE | RECONCILIATION',
  RULE_TYPE                 STRING         NOT NULL,
  COLUMN_NAME               STRING,
  SEVERITY                  STRING         NOT NULL COMMENT 'ERROR | WARN',
  STATUS                    STRING         NOT NULL COMMENT 'PASSED | FAILED | SKIPPED',
  CHECKED_COUNT             BIGINT                  COMMENT 'Rows (or files) checked',
  FAILED_COUNT              BIGINT                  COMMENT 'Rows (or keys / files) that broke the rule',
  EXPECTED_VALUE            STRING                  COMMENT 'What the rule expects, e.g. source rows = 81',
  ACTUAL_VALUE              STRING                  COMMENT 'What was found, e.g. stage rows = 81',
  FAILED_SAMPLE             STRING                  COMMENT 'Up to 5 failing values, for a quick look',
  SOURCE_FILE               STRING                  COMMENT 'File checked (raw/... before load, archive/... after load); null for run-level checks',
  MESSAGE                   STRING                  COMMENT 'Result in plain words',
  TASK_KEY                  STRING                  COMMENT 'Job task that ran the check',
  CHECKED_AT                TIMESTAMP      NOT NULL,
  CONSTRAINT pk_dq_results PRIMARY KEY (RESULT_ID),
  CONSTRAINT fk_dq_results_rule FOREIGN KEY (RULE_ID) REFERENCES retail_insights.metadata.dq_rules (RULE_ID)
)
COMMENT 'Data-quality and reconciliation results of the stage loads';

-- -------------------------------------------------------------
-- 10. dq_logs: one summary row per table per run, any layer (details in dq_results)
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.dq_logs (
  DQ_LOG_ID                 STRING         NOT NULL COMMENT 'UUID of this summary',
  RUN_ID                    STRING         NOT NULL COMMENT 'Workflow / notebook run id (= execution_log.run_id)',
  BATCH_ID                  INT                     COMMENT '5-digit batch loaded in this run (null: nothing loaded)',
  OBJECT_NAME               STRING         NOT NULL,
  TARGET_TABLE              STRING         NOT NULL,
  DELTA_COLUMN              STRING                  COMMENT 'Delta column used for the load (object_config.delta_column of the layer)',
  FILES_CHECKED             INT                     COMMENT 'Stage: source files checked in this run; bronze: stage batches merged',
  ROWS_LOADED               BIGINT                  COMMENT 'Rows inserted into stage in this run',
  RULES_CHECKED             INT                     COMMENT 'Results written to dq_results in this run',
  PASSED                    INT,
  FAILED_ERROR              INT                     COMMENT 'Failed ERROR rules (the task fails)',
  FAILED_WARN               INT                     COMMENT 'Failed WARN rules (logged only)',
  SKIPPED                   INT,
  DQ_STATUS                 STRING         NOT NULL COMMENT 'PASSED | PASSED_WITH_WARNINGS | FAILED',
  MESSAGE                   STRING                  COMMENT 'Failed rules in plain words, or why the table stopped',
  TASK_KEY                  STRING                  COMMENT 'Job task that ran the checks',
  STARTED_AT                TIMESTAMP      NOT NULL,
  ENDED_AT                  TIMESTAMP      NOT NULL,
  CONSTRAINT pk_dq_logs PRIMARY KEY (DQ_LOG_ID)
)
COMMENT 'Data-quality summary: one row per table per run (stage, bronze, silver, gold)';

-- -------------------------------------------------------------
-- 11. silver_quarantine: silver rows that failed validation (self-healing, record level)
--     Written by the silver notebooks (get_increment_silver). Every silver run retries the rows that are not
--     RESOLVED, with their current bronze version, before it loads new bronze batches.
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS retail_insights.metadata.silver_quarantine (
  QUARANTINE_ID             STRING         NOT NULL COMMENT 'Unique id of the entry (uuid)',
  OBJECT_NAME               STRING         NOT NULL COMMENT 'Entity name, e.g. order_items',
  LAYER                     STRING         NOT NULL COMMENT 'Layer that rejected the row: SILVER',
  TARGET_TABLE              STRING         NOT NULL COMMENT 'Silver table the row is waiting for',
  BUSINESS_KEY              STRING         NOT NULL COMMENT 'Business key value(s) joined with |, e.g. OI000123',
  LH_KEY_HASH               STRING         NOT NULL COMMENT 'MD5 of the business key (= bronze / silver LH_KEY_HASH); one open entry per key',
  BRONZE_BATCH_ID           INT                     COMMENT 'Bronze LH_BATCH_ID of the version that was rejected',
  BRONZE_ROW_ID             BIGINT                  COMMENT 'Bronze LH_ROW_ID of the record',
  REASONS                   STRING         NOT NULL COMMENT 'Why the row was rejected, separated by ; (bad value, reject rule, missing parent)',
  RECORD                    STRING                  COMMENT 'The bronze business columns of the rejected version as JSON',
  STATUS                    STRING         NOT NULL COMMENT 'OPEN (retried every run) | EXHAUSTED (still retried, failed 3 tries or more: needs attention) | RESOLVED (loaded into silver)',
  ATTEMPTS                  INT            NOT NULL COMMENT 'Tries of this bronze version (back to 1 when a newer version arrives)',
  FIRST_SEEN_DTS            TIMESTAMP      NOT NULL COMMENT 'When the key was first rejected',
  LAST_ATTEMPT_DTS          TIMESTAMP      NOT NULL COMMENT 'When the row was last tried',
  RESOLVED_DTS              TIMESTAMP               COMMENT 'When the row loaded into silver',
  LAST_RUN_ID               STRING                  COMMENT 'Job run id of the last try',
  RESOLVED_RUN_ID           STRING                  COMMENT 'Job run id that loaded it',
  RESOLVED_BATCH_ID         INT                     COMMENT 'Silver LH_BATCH_ID that loaded it',
  CONSTRAINT pk_silver_quarantine PRIMARY KEY (QUARANTINE_ID)
)
CLUSTER BY (OBJECT_NAME, STATUS)
COMMENT 'Self-healing: silver rows that failed validation, retried by every silver run until they load';
