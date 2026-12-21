-- Phase 4.2 validation: file checks and error/ routing
-- Run in the SQL editor (serverless) after 01_validate_landing_files with dry_run = false.

-- 1. Files still in raw/ per object (good files only).
--    Expected: 65 files in total (70 delivered - 5 rejected).
SELECT regexp_extract(path, 'raw/retail_pos/([a-z_]+)/', 1) AS object_name,
       count(*)                                              AS files_in_raw
FROM read_files('/Volumes/retail_insights/landing/raw_files/raw/retail_pos/',
                format => 'binaryFile', recursiveFileLookup => true)
GROUP BY 1
ORDER BY 1;

-- 2. Files now in error/. Expected: exactly the 5 bad files.
SELECT replace(path, 'dbfs:/Volumes/retail_insights/landing/raw_files/', '') AS error_file, length AS bytes
FROM read_files('/Volumes/retail_insights/landing/raw_files/error/',
                format => 'binaryFile', recursiveFileLookup => true)
ORDER BY 1;

-- 3. error_log: one row per failed check. Expected 5 rows:
--    customers FILE_CHECK_3, orders FILE_CHECK_7, payments FILE_CHECK_2,
--    returns FILE_CHECK_4, stores FILE_CHECK_8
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
