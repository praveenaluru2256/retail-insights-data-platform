-- Phase 4.2 validation: file checks and error/ routing (layout raw/<system>/<object>.<ext>, ADR-020)
-- Run after 01_validate_landing_files (dry_run = false) or 02_load_stage.

-- 1. Files still waiting in raw/ per system folder (only valid <object>.<ext> files stay).
SELECT split(replace(path, 'dbfs:/Volumes/retail_insights/landing/raw_files/raw/', ''), '/')[0] AS system_folder,
       collect_list(regexp_extract(path, '([^/]+)$', 1))                                    AS files
FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/',
                format => 'binaryFile', recursiveFileLookup => true)
GROUP BY 1
ORDER BY 1;

-- 2. Files in error/<system>/YYYY/MM/DD/. Expected: the 5 bad files of the history, of which read_files lists 4:
--    it skips 0-byte files, so the empty error/workday/2026/01/06/stores_20260106.csv (check 3) is not shown.
SELECT replace(path, 'dbfs:/Volumes/retail_insights/landing/raw_files/', '') AS error_file, length AS bytes
FROM read_files('/Volumes/retail_insights/landing/raw_files/error/',
                format => 'binaryFile', recursiveFileLookup => true)
ORDER BY 1;

-- 3. error_log: one row per failed check, e.g. orders FILE_CHECK_2 (orders.csv), stores FILE_CHECK_3 (empty),
--    unrecognised FILE_CHECK_1 (payment.csv, returns_20260105.json, customers_20260231.csv).
--    History migrated from the old layout keeps its earlier codes.
SELECT object_name, error_code, severity, source_file, error_message, run_id, created_at
FROM retail_insights.metadata.error_log
WHERE error_type = 'FILE_VALIDATION'
ORDER BY object_name, error_code;

-- 4. No file is logged twice (re-runs are idempotent). Expected: 0 rows.
SELECT source_file, error_code, count(*) AS times_logged
FROM retail_insights.metadata.error_log
WHERE error_type = 'FILE_VALIDATION'
GROUP BY source_file, error_code
HAVING count(*) > 1;

-- 5. One notification per object with rejects. Expected: 5 rows (status LOGGED).
SELECT object_id, severity, subject, status, created_at
FROM retail_insights.metadata.notification_log
WHERE subject LIKE '%moved to error/%'
ORDER BY object_id;
