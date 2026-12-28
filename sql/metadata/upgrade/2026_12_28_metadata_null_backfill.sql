-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- One-off backfill of metadata columns that older runs left NULL (2026-12-28)
--
-- The framework now fills these itself (RunContext reads job_id / task_key from the notebook context and the
-- run-as user from current_user(); DQRun links errors to their execution_log row; every layer sets
-- last_load_date). This script repairs the rows written before that. Safe to run again: it only touches NULLs
-- (and the Spark session ids written as EXECUTED_BY).
--
-- Run once: SQL editor -> paste -> Run all. Needs the system tables (system.lakeflow.*) for job ids.
-- Left NULL on purpose: JOB_ID / TASK_KEY of interactive runs (RUN_ID 'manual-...': no job), and the
-- RECORD_PAYLOAD of RUNTIME errors logged before the traceback was stored.
-- =============================================================

-- 1. batch_log.JOB_ID: the job each run belongs to (Databricks' own run history)
MERGE INTO retail_insights.metadata.batch_log b
USING (SELECT DISTINCT CAST(run_id AS STRING) AS RUN_ID, CAST(job_id AS STRING) AS JOB_ID
       FROM system.lakeflow.job_run_timeline) j
ON b.RUN_ID = j.RUN_ID
WHEN MATCHED AND b.JOB_ID IS NULL THEN UPDATE SET b.JOB_ID = j.JOB_ID;

-- 2. batch_log.TASK_KEY: the first task of the run that logged a load (it allocated the batch);
--    task keys follow <layer>_<object> (STAGE_CUSTOMERS, GOLD_DIM_STORE)
MERGE INTO retail_insights.metadata.batch_log b
USING (SELECT RUN_ID, upper(concat(LAYER, '_', OBJECT_NAME)) AS TASK_KEY
       FROM retail_insights.metadata.execution_log
       WHERE STATUS <> 'SKIPPED'
       QUALIFY row_number() OVER (PARTITION BY RUN_ID ORDER BY START_TS) = 1) e
ON b.RUN_ID = e.RUN_ID
WHEN MATCHED AND b.TASK_KEY IS NULL AND lower(b.RUN_ID) NOT LIKE 'manual-%'
  THEN UPDATE SET b.TASK_KEY = e.TASK_KEY;

-- 3. batch_log.EXECUTED_BY: older runs stored the serverless Spark session id (SPARK-<uuid>) instead of the
--    identity; every run so far ran as the workspace owner (the user running this script)
UPDATE retail_insights.metadata.batch_log
SET EXECUTED_BY = upper(current_user())
WHERE EXECUTED_BY IS NULL OR EXECUTED_BY LIKE 'SPARK-%';

-- 4. dq_results.TASK_KEY and dq_logs.TASK_KEY of job runs: <layer>_<object>, the layer taken from the target
--    table's schema (RETAIL_INSIGHTS.STAGE_WORKDAY.STORES -> STAGE)
UPDATE retail_insights.metadata.dq_results
SET TASK_KEY = upper(concat(split(split(TARGET_TABLE, '[.]')[1], '_')[0], '_', OBJECT_NAME))
WHERE TASK_KEY IS NULL AND lower(RUN_ID) NOT LIKE 'manual-%';

UPDATE retail_insights.metadata.dq_logs
SET TASK_KEY = upper(concat(split(split(TARGET_TABLE, '[.]')[1], '_')[0], '_', OBJECT_NAME))
WHERE TASK_KEY IS NULL AND lower(RUN_ID) NOT LIKE 'manual-%';

-- 5. execution_error.EXECUTION_ID: the load (execution_log) of the same run, object and layer that started
--    last before the error
MERGE INTO retail_insights.metadata.execution_error t
USING (SELECT e.ERROR_ID, l.EXECUTION_ID
       FROM retail_insights.metadata.execution_error e
       JOIN retail_insights.metadata.execution_log l
         ON l.RUN_ID = e.RUN_ID AND l.OBJECT_ID = e.OBJECT_ID AND l.LAYER = e.LAYER AND l.START_TS <= e.CREATED_AT
       QUALIFY row_number() OVER (PARTITION BY e.ERROR_ID ORDER BY l.START_TS DESC) = 1) s
ON t.ERROR_ID = s.ERROR_ID
WHEN MATCHED AND t.EXECUTION_ID IS NULL THEN UPDATE SET t.EXECUTION_ID = s.EXECUTION_ID;

-- 6. error_notification.EXECUTION_ID: the same rule (no layer column: run + object)
MERGE INTO retail_insights.metadata.error_notification t
USING (SELECT n.NOTIFICATION_ID, l.EXECUTION_ID
       FROM retail_insights.metadata.error_notification n
       JOIN retail_insights.metadata.execution_log l
         ON l.RUN_ID = n.RUN_ID AND l.OBJECT_ID = n.OBJECT_ID AND l.START_TS <= n.CREATED_AT
       QUALIFY row_number() OVER (PARTITION BY n.NOTIFICATION_ID ORDER BY l.START_TS DESC) = 1) s
ON t.NOTIFICATION_ID = s.NOTIFICATION_ID
WHEN MATCHED AND t.EXECUTION_ID IS NULL THEN UPDATE SET t.EXECUTION_ID = s.EXECUTION_ID;

-- 7. execution_error.RECORD_PAYLOAD of DATA_QUALITY errors: the failing values, or expected vs actual
MERGE INTO retail_insights.metadata.execution_error t
USING (SELECT e.ERROR_ID,
              coalesce(q.FAILED_SAMPLE, concat('EXPECTED ', coalesce(q.EXPECTED_VALUE, '?'), '; ACTUAL ',
                                               coalesce(q.ACTUAL_VALUE, '?'))) AS PAYLOAD
       FROM retail_insights.metadata.execution_error e
       JOIN retail_insights.metadata.dq_results q ON q.RUN_ID = e.RUN_ID AND q.RULE_ID = e.RECORD_KEY
       WHERE e.ERROR_TYPE = 'DATA_QUALITY' AND q.STATUS = 'FAILED'
       QUALIFY row_number() OVER (PARTITION BY e.ERROR_ID ORDER BY q.CHECKED_AT DESC) = 1) s
ON t.ERROR_ID = s.ERROR_ID
WHEN MATCHED AND t.RECORD_PAYLOAD IS NULL THEN UPDATE SET t.RECORD_PAYLOAD = s.PAYLOAD;

-- 8. execution_error RECORD_KEY / RECORD_PAYLOAD of FILE_VALIDATION errors: the HEADER rule that rejected the file
MERGE INTO retail_insights.metadata.execution_error t
USING (SELECT e.ERROR_ID, q.RULE_ID,
              concat('EXPECTED ', coalesce(q.EXPECTED_VALUE, '?'), '; ACTUAL ', coalesce(q.ACTUAL_VALUE, '?')) AS PAYLOAD
       FROM retail_insights.metadata.execution_error e
       JOIN retail_insights.metadata.dq_results q
         ON q.RUN_ID = e.RUN_ID AND q.OBJECT_NAME = e.OBJECT_NAME AND q.RULE_GROUP = 'HEADER' AND q.STATUS = 'FAILED'
        AND q.SEVERITY = 'ERROR' AND (e.SOURCE_FILE IS NULL OR q.SOURCE_FILE = e.SOURCE_FILE)
       WHERE e.ERROR_TYPE = 'FILE_VALIDATION'
       QUALIFY row_number() OVER (PARTITION BY e.ERROR_ID ORDER BY q.CHECKED_AT DESC) = 1) s
ON t.ERROR_ID = s.ERROR_ID
WHEN MATCHED THEN UPDATE SET t.RECORD_KEY = coalesce(t.RECORD_KEY, s.RULE_ID),
                             t.RECORD_PAYLOAD = coalesce(t.RECORD_PAYLOAD, s.PAYLOAD);

-- 9. object_state.LAST_LOAD_DATE of BRONZE / SILVER / GOLD: the CST date of the last successful load
UPDATE retail_insights.metadata.object_state
SET LAST_LOAD_DATE = to_date(from_utc_timestamp(LAST_SUCCESS_AT, 'America/Chicago'))
WHERE LAST_LOAD_DATE IS NULL AND LAST_SUCCESS_AT IS NOT NULL;

-- 10. Check: NULLs left in the columns repaired above
SELECT 'batch_log.JOB_ID (job runs)' AS COL, count_if(JOB_ID IS NULL AND lower(RUN_ID) NOT LIKE 'manual-%') AS NULLS
FROM retail_insights.metadata.batch_log
UNION ALL SELECT 'batch_log.TASK_KEY (job runs)', count_if(TASK_KEY IS NULL AND lower(RUN_ID) NOT LIKE 'manual-%') FROM retail_insights.metadata.batch_log
UNION ALL SELECT 'batch_log.EXECUTED_BY spark id', count_if(EXECUTED_BY IS NULL OR EXECUTED_BY LIKE 'SPARK-%') FROM retail_insights.metadata.batch_log
UNION ALL SELECT 'dq_results.TASK_KEY (job runs)', count_if(TASK_KEY IS NULL AND lower(RUN_ID) NOT LIKE 'manual-%') FROM retail_insights.metadata.dq_results
UNION ALL SELECT 'dq_logs.TASK_KEY (job runs)', count_if(TASK_KEY IS NULL AND lower(RUN_ID) NOT LIKE 'manual-%') FROM retail_insights.metadata.dq_logs
UNION ALL SELECT 'execution_error.EXECUTION_ID', count_if(EXECUTION_ID IS NULL) FROM retail_insights.metadata.execution_error
UNION ALL SELECT 'error_notification.EXECUTION_ID', count_if(EXECUTION_ID IS NULL) FROM retail_insights.metadata.error_notification
UNION ALL SELECT 'execution_error.RECORD_PAYLOAD (DQ / file)', count_if(RECORD_PAYLOAD IS NULL AND ERROR_TYPE <> 'RUNTIME') FROM retail_insights.metadata.execution_error
UNION ALL SELECT 'object_state.LAST_LOAD_DATE', count_if(LAST_LOAD_DATE IS NULL) FROM retail_insights.metadata.object_state;
