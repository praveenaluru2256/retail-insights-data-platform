-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- upgrade/2026_12_28_upper_case_2_restore.sql
-- One-time upgrade of an EXISTING workspace to UPPER CASE metadata (column names and names / codes).
-- A new workspace does not need it: 01_create_metadata_tables.sql already creates UPPER CASE tables.
--
-- Run order (SQL Editor, with no job running - pause the schedules first):
--   1. upgrade/2026_12_28_upper_case_1_backup.sql   copies every metadata table to bak_<table>, then drops it
--   2. 01_create_metadata_tables.sql                creates the tables again, UPPER CASE column names
--   3. upgrade/2026_12_28_upper_case_2_restore.sql  copies the rows back in UPPER CASE, checks the row counts
--   4. 02_seed_object_config.sql                    (optional) re-applies the seed, UPPER CASE values
--   5. the DROP TABLE bak_* block at the end of step 3, once the counts match
-- Kept as they are: file paths, emails, messages, record payloads, SQL expressions, accepted values.
-- =============================================================

-- 3. Copy the rows back (parents before children); names and codes in UPPER CASE

INSERT INTO retail_insights.metadata.object_config (OBJECT_ID, OBJECT_NAME, LAYER, SOURCE_SYSTEM, SOURCE_FORMAT, SOURCE_LOCATION, TARGET_TABLE, BUSINESS_KEY, SCD_TYPE, DELTA_COLUMN, IS_ACTIVE, UPDATED_AT, DELIVERY_MODE, LAST_RUN_ID, LAST_EXECUTION_STATUS)
SELECT OBJECT_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(LAYER) AS LAYER, upper(SOURCE_SYSTEM) AS SOURCE_SYSTEM, upper(SOURCE_FORMAT) AS SOURCE_FORMAT, CASE WHEN SOURCE_LOCATION LIKE 'raw/%' THEN SOURCE_LOCATION ELSE upper(SOURCE_LOCATION) END AS SOURCE_LOCATION, upper(TARGET_TABLE) AS TARGET_TABLE, upper(BUSINESS_KEY) AS BUSINESS_KEY, SCD_TYPE, upper(DELTA_COLUMN) AS DELTA_COLUMN, IS_ACTIVE, UPDATED_AT, upper(DELIVERY_MODE) AS DELIVERY_MODE, LAST_RUN_ID, upper(LAST_EXECUTION_STATUS) AS LAST_EXECUTION_STATUS
FROM retail_insights.metadata.bak_object_config;

INSERT INTO retail_insights.metadata.object_state (OBJECT_ID, OBJECT_NAME, LAYER, DELTA_COLUMN, WATERMARK, LAST_LOAD_DATE, LAST_LOADED_RUN_ID, LAST_SUCCESS_AT, CONSECUTIVE_FAILURES, UPDATED_AT)
SELECT OBJECT_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(LAYER) AS LAYER, upper(DELTA_COLUMN) AS DELTA_COLUMN, WATERMARK, LAST_LOAD_DATE, LAST_LOADED_RUN_ID, LAST_SUCCESS_AT, CONSECUTIVE_FAILURES, UPDATED_AT
FROM retail_insights.metadata.bak_object_state;

INSERT INTO retail_insights.metadata.execution_log (OBJECT_ID, OBJECT_NAME, EXECUTION_ID, RUN_ID, LAYER, STATUS, START_TS, END_TS, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED)
SELECT OBJECT_ID, upper(OBJECT_NAME) AS OBJECT_NAME, EXECUTION_ID, RUN_ID, upper(LAYER) AS LAYER, upper(STATUS) AS STATUS, START_TS, END_TS, ROWS_INSERTED, ROWS_UPDATED, ROWS_DELETED
FROM retail_insights.metadata.bak_execution_log;

INSERT INTO retail_insights.metadata.execution_error (ERROR_ID, EXECUTION_ID, RUN_ID, OBJECT_ID, OBJECT_NAME, LAYER, ERROR_TYPE, ERROR_CODE, ERROR_MESSAGE, SOURCE_FILE, RECORD_KEY, RECORD_PAYLOAD, SEVERITY, CREATED_AT)
SELECT ERROR_ID, EXECUTION_ID, RUN_ID, OBJECT_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(LAYER) AS LAYER, upper(ERROR_TYPE) AS ERROR_TYPE, upper(ERROR_CODE) AS ERROR_CODE, ERROR_MESSAGE, SOURCE_FILE, CASE WHEN upper(ERROR_TYPE) = 'DATA_QUALITY' THEN upper(RECORD_KEY) ELSE RECORD_KEY END AS RECORD_KEY, RECORD_PAYLOAD, upper(SEVERITY) AS SEVERITY, CREATED_AT
FROM retail_insights.metadata.bak_execution_error;

INSERT INTO retail_insights.metadata.error_notification (NOTIFICATION_ID, RUN_ID, EXECUTION_ID, OBJECT_ID, CHANNEL, SEVERITY, RECIPIENTS, SUBJECT, MESSAGE, STATUS, CREATED_AT)
SELECT NOTIFICATION_ID, RUN_ID, EXECUTION_ID, OBJECT_ID, upper(CHANNEL) AS CHANNEL, upper(SEVERITY) AS SEVERITY, RECIPIENTS, SUBJECT, MESSAGE, upper(STATUS) AS STATUS, CREATED_AT
FROM retail_insights.metadata.bak_error_notification;

INSERT INTO retail_insights.metadata.batch_log (BATCH_ID, RUN_ID, JOB_ID, TASK_KEY, EXECUTED_BY, CREATED_AT)
SELECT BATCH_ID, RUN_ID, JOB_ID, upper(TASK_KEY) AS TASK_KEY, EXECUTED_BY, CREATED_AT
FROM retail_insights.metadata.bak_batch_log;

INSERT INTO retail_insights.metadata.delivery_log (DAY, DELIVERY_DATE, FILES, `ROWS`, S3_KEYS, DELIVERED_AT)
SELECT DAY, DELIVERY_DATE, FILES, `ROWS`, S3_KEYS, DELIVERED_AT
FROM retail_insights.metadata.bak_delivery_log;

INSERT INTO retail_insights.metadata.dq_rules (RULE_ID, OBJECT_NAME, TARGET_TABLE, RULE_GROUP, RULE_TYPE, COLUMN_NAME, ACCEPTED_VALUES, REF_TABLE, REF_COLUMN, EXPRESSION, THRESHOLD, SEVERITY, IS_ACTIVE, DESCRIPTION, CREATED_AT, UPDATED_AT)
SELECT upper(RULE_ID) AS RULE_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(TARGET_TABLE) AS TARGET_TABLE, upper(RULE_GROUP) AS RULE_GROUP, upper(RULE_TYPE) AS RULE_TYPE, upper(COLUMN_NAME) AS COLUMN_NAME, ACCEPTED_VALUES, upper(REF_TABLE) AS REF_TABLE, upper(REF_COLUMN) AS REF_COLUMN, EXPRESSION, THRESHOLD, upper(SEVERITY) AS SEVERITY, IS_ACTIVE, DESCRIPTION, CREATED_AT, UPDATED_AT
FROM retail_insights.metadata.bak_dq_rules;

INSERT INTO retail_insights.metadata.dq_results (RESULT_ID, RUN_ID, BATCH_ID, RULE_ID, OBJECT_NAME, TARGET_TABLE, RULE_GROUP, RULE_TYPE, COLUMN_NAME, SEVERITY, STATUS, CHECKED_COUNT, FAILED_COUNT, EXPECTED_VALUE, ACTUAL_VALUE, FAILED_SAMPLE, SOURCE_FILE, MESSAGE, TASK_KEY, CHECKED_AT)
SELECT RESULT_ID, RUN_ID, BATCH_ID, upper(RULE_ID) AS RULE_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(TARGET_TABLE) AS TARGET_TABLE, upper(RULE_GROUP) AS RULE_GROUP, upper(RULE_TYPE) AS RULE_TYPE, upper(COLUMN_NAME) AS COLUMN_NAME, upper(SEVERITY) AS SEVERITY, upper(STATUS) AS STATUS, CHECKED_COUNT, FAILED_COUNT, EXPECTED_VALUE, ACTUAL_VALUE, FAILED_SAMPLE, SOURCE_FILE, MESSAGE, upper(TASK_KEY) AS TASK_KEY, CHECKED_AT
FROM retail_insights.metadata.bak_dq_results;

INSERT INTO retail_insights.metadata.dq_logs (DQ_LOG_ID, RUN_ID, BATCH_ID, OBJECT_NAME, TARGET_TABLE, DELTA_COLUMN, FILES_CHECKED, ROWS_LOADED, RULES_CHECKED, PASSED, FAILED_ERROR, FAILED_WARN, SKIPPED, DQ_STATUS, MESSAGE, TASK_KEY, STARTED_AT, ENDED_AT)
SELECT DQ_LOG_ID, RUN_ID, BATCH_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(TARGET_TABLE) AS TARGET_TABLE, upper(DELTA_COLUMN) AS DELTA_COLUMN, FILES_CHECKED, ROWS_LOADED, RULES_CHECKED, PASSED, FAILED_ERROR, FAILED_WARN, SKIPPED, upper(DQ_STATUS) AS DQ_STATUS, MESSAGE, upper(TASK_KEY) AS TASK_KEY, STARTED_AT, ENDED_AT
FROM retail_insights.metadata.bak_dq_logs;

INSERT INTO retail_insights.metadata.silver_quarantine (QUARANTINE_ID, OBJECT_NAME, LAYER, TARGET_TABLE, BUSINESS_KEY, LH_KEY_HASH, BRONZE_BATCH_ID, BRONZE_ROW_ID, REASONS, RECORD, STATUS, ATTEMPTS, FIRST_SEEN_DTS, LAST_ATTEMPT_DTS, RESOLVED_DTS, LAST_RUN_ID, RESOLVED_RUN_ID, RESOLVED_BATCH_ID)
SELECT QUARANTINE_ID, upper(OBJECT_NAME) AS OBJECT_NAME, upper(LAYER) AS LAYER, upper(TARGET_TABLE) AS TARGET_TABLE, BUSINESS_KEY, LH_KEY_HASH, BRONZE_BATCH_ID, BRONZE_ROW_ID, REASONS, RECORD, upper(STATUS) AS STATUS, ATTEMPTS, FIRST_SEEN_DTS, LAST_ATTEMPT_DTS, RESOLVED_DTS, LAST_RUN_ID, RESOLVED_RUN_ID, RESOLVED_BATCH_ID
FROM retail_insights.metadata.bak_silver_quarantine;

-- 4. Check: every table must show the same row count before and after (ok = true on all 11 rows)
SELECT 'object_config' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_object_config) AS before, (SELECT count(*) FROM retail_insights.metadata.object_config) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_object_config) = (SELECT count(*) FROM retail_insights.metadata.object_config) AS ok
UNION ALL
SELECT 'object_state' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_object_state) AS before, (SELECT count(*) FROM retail_insights.metadata.object_state) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_object_state) = (SELECT count(*) FROM retail_insights.metadata.object_state) AS ok
UNION ALL
SELECT 'execution_log' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_execution_log) AS before, (SELECT count(*) FROM retail_insights.metadata.execution_log) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_execution_log) = (SELECT count(*) FROM retail_insights.metadata.execution_log) AS ok
UNION ALL
SELECT 'execution_error' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_execution_error) AS before, (SELECT count(*) FROM retail_insights.metadata.execution_error) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_execution_error) = (SELECT count(*) FROM retail_insights.metadata.execution_error) AS ok
UNION ALL
SELECT 'error_notification' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_error_notification) AS before, (SELECT count(*) FROM retail_insights.metadata.error_notification) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_error_notification) = (SELECT count(*) FROM retail_insights.metadata.error_notification) AS ok
UNION ALL
SELECT 'batch_log' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_batch_log) AS before, (SELECT count(*) FROM retail_insights.metadata.batch_log) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_batch_log) = (SELECT count(*) FROM retail_insights.metadata.batch_log) AS ok
UNION ALL
SELECT 'delivery_log' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_delivery_log) AS before, (SELECT count(*) FROM retail_insights.metadata.delivery_log) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_delivery_log) = (SELECT count(*) FROM retail_insights.metadata.delivery_log) AS ok
UNION ALL
SELECT 'dq_rules' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_dq_rules) AS before, (SELECT count(*) FROM retail_insights.metadata.dq_rules) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_dq_rules) = (SELECT count(*) FROM retail_insights.metadata.dq_rules) AS ok
UNION ALL
SELECT 'dq_results' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_dq_results) AS before, (SELECT count(*) FROM retail_insights.metadata.dq_results) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_dq_results) = (SELECT count(*) FROM retail_insights.metadata.dq_results) AS ok
UNION ALL
SELECT 'dq_logs' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_dq_logs) AS before, (SELECT count(*) FROM retail_insights.metadata.dq_logs) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_dq_logs) = (SELECT count(*) FROM retail_insights.metadata.dq_logs) AS ok
UNION ALL
SELECT 'silver_quarantine' AS table_name, (SELECT count(*) FROM retail_insights.metadata.bak_silver_quarantine) AS before, (SELECT count(*) FROM retail_insights.metadata.silver_quarantine) AS after, (SELECT count(*) FROM retail_insights.metadata.bak_silver_quarantine) = (SELECT count(*) FROM retail_insights.metadata.silver_quarantine) AS ok;

-- 5. Once every row above shows ok = true, remove the backups (select the lines below and run them):
-- DROP TABLE retail_insights.metadata.bak_object_config;
-- DROP TABLE retail_insights.metadata.bak_object_state;
-- DROP TABLE retail_insights.metadata.bak_execution_log;
-- DROP TABLE retail_insights.metadata.bak_execution_error;
-- DROP TABLE retail_insights.metadata.bak_error_notification;
-- DROP TABLE retail_insights.metadata.bak_batch_log;
-- DROP TABLE retail_insights.metadata.bak_delivery_log;
-- DROP TABLE retail_insights.metadata.bak_dq_rules;
-- DROP TABLE retail_insights.metadata.bak_dq_results;
-- DROP TABLE retail_insights.metadata.bak_dq_logs;
-- DROP TABLE retail_insights.metadata.bak_silver_quarantine;
