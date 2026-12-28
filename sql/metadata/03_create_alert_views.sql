-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Pipeline alerts: one row per problem the pipeline recorded in the metadata tables
--
-- Run once per workspace after 01_create_metadata_tables.sql (SQL editor -> Run all).
-- Used by the two Databricks SQL alerts in sql/alerts/ (they email the new rows every hour),
-- and handy on its own:  SELECT * FROM retail_insights.metadata.v_pipeline_issues ORDER BY DETECTED_AT DESC;
--
-- Every row carries CHECK_QUERY: a ready SQL statement to paste into the SQL editor to look at that problem.
--
--   ISSUE_TYPE                 SEVERITY            source              when
--   RUN_FAILED                 ERROR               execution_log       a load ended FAILED and logged no error row
--   ERROR_RUNTIME /            CRITICAL | ERROR |  execution_error     the framework logged an error (data-quality
--   ERROR_FILE_VALIDATION      WARNING                                  errors come from dq_results instead)
--   DQ_ERROR                   ERROR               dq_results          an ERROR data-quality rule failed (task fails)
--   DQ_WARN                    WARN                dq_results          a WARN data-quality rule failed (logged only)
--   QUARANTINE_EXHAUSTED       WARNING             silver_quarantine   a silver record failed its 3rd try (once)
--
-- DETECTED_AT is UTC (like every metadata timestamp); the alerts show it in CST.
-- Literals that contain a quote use double quotes ("... = '"): Databricks SQL reads '' as two empty strings,
-- not as an escaped quote.
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.metadata.v_pipeline_issues
COMMENT 'Pipeline problems (failed loads, logged errors, failed data-quality rules, exhausted quarantine) with a CHECK_QUERY to investigate each one; read by the pipeline email alerts'
AS
-- 1. Loads that ended FAILED without an error row (an error row is reported by part 2 with its message)
SELECT
  'RUN_FAILED'                                                    AS ISSUE_TYPE,
  'ERROR'                                                         AS SEVERITY,
  l.LAYER                                                         AS LAYER,
  l.OBJECT_NAME                                                   AS OBJECT_NAME,
  coalesce(l.END_TS, l.START_TS)                                  AS DETECTED_AT,
  l.RUN_ID                                                        AS RUN_ID,
  concat('LOAD ', l.EXECUTION_ID, ' ENDED FAILED')                AS DETAIL,
  concat("SELECT * FROM retail_insights.metadata.execution_log WHERE EXECUTION_ID = '", l.EXECUTION_ID,
         "'; -- then open the job run ", l.RUN_ID, " in Jobs & Pipelines -> Runs for the task output")
                                                                  AS CHECK_QUERY
FROM retail_insights.metadata.execution_log l
WHERE l.STATUS = 'FAILED'
  AND NOT EXISTS (SELECT 1 FROM retail_insights.metadata.execution_error e WHERE e.EXECUTION_ID = l.EXECUTION_ID)

UNION ALL

-- 2. Errors the framework logged (runtime crashes, rejected files); data-quality errors are part 3
SELECT
  concat('ERROR_', e.ERROR_TYPE),
  e.SEVERITY,
  e.LAYER,
  e.OBJECT_NAME,
  e.CREATED_AT,
  e.RUN_ID,
  concat_ws(': ', e.ERROR_CODE, left(e.ERROR_MESSAGE, 300), e.SOURCE_FILE),
  concat("SELECT * FROM retail_insights.metadata.execution_error WHERE ERROR_ID = '", e.ERROR_ID, "';")
FROM retail_insights.metadata.execution_error e
WHERE e.ERROR_TYPE <> 'DATA_QUALITY'

UNION ALL

-- 3. Failed data-quality rules (ERROR fails the task, WARN is logged only)
SELECT
  concat('DQ_', d.SEVERITY),
  d.SEVERITY,
  upper(split(split(d.TARGET_TABLE, '[.]')[1], '_')[0]),           -- RETAIL_INSIGHTS.STAGE_WORKDAY.STORES -> STAGE
  d.OBJECT_NAME,
  d.CHECKED_AT,
  d.RUN_ID,
  concat(d.RULE_ID, ': ', coalesce(d.MESSAGE, ''), ' (FAILED ', coalesce(cast(d.FAILED_COUNT AS STRING), '?'),
         ' OF ', coalesce(cast(d.CHECKED_COUNT AS STRING), '?'), ')'),
  concat('SELECT r.RULE_ID, r.RULE_TYPE, r.COLUMN_NAME, r.EXPRESSION, q.EXPECTED_VALUE, q.ACTUAL_VALUE, q.FAILED_SAMPLE, ',
         'q.SOURCE_FILE FROM retail_insights.metadata.dq_results q JOIN retail_insights.metadata.dq_rules r USING (RULE_ID) ',
         "WHERE q.RESULT_ID = '", d.RESULT_ID, "';")
FROM retail_insights.metadata.dq_results d
WHERE d.STATUS = 'FAILED'

UNION ALL

-- 4. Silver records that just failed their 3rd try (reported once; they keep being retried)
SELECT
  'QUARANTINE_EXHAUSTED',
  'WARNING',
  q.LAYER,
  q.OBJECT_NAME,
  q.LAST_ATTEMPT_DTS,
  q.LAST_RUN_ID,
  concat(q.BUSINESS_KEY, ': ', left(q.REASONS, 300)),
  concat('SELECT QUARANTINE_ID, BUSINESS_KEY, REASONS, ATTEMPTS, RECORD FROM retail_insights.metadata.silver_quarantine ',
         "WHERE QUARANTINE_ID = '", q.QUARANTINE_ID, "';")
FROM retail_insights.metadata.silver_quarantine q
WHERE q.STATUS = 'EXHAUSTED'
  AND q.ATTEMPTS = 3;
