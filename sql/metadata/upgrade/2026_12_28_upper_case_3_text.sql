-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- upgrade/2026_12_28_upper_case_3_text.sql
-- One-time follow-up to the UPPER CASE metadata upgrade (after 1_backup, 01, 2_restore): the remaining text values
-- (file paths, emails, messages, descriptions, reasons, expected / actual values, samples, S3 keys) to UPPER CASE.
-- Not changed: dq_rules.EXPRESSION and ACCEPTED_VALUES (compared with the data and with file names) and
-- silver_quarantine.RECORD (exact copy of the rejected source row). Safe to re-run.
-- =============================================================
UPDATE retail_insights.metadata.object_config SET SOURCE_LOCATION = upper(SOURCE_LOCATION) WHERE SOURCE_LOCATION <> upper(SOURCE_LOCATION);
UPDATE retail_insights.metadata.execution_error SET ERROR_MESSAGE = upper(ERROR_MESSAGE), SOURCE_FILE = upper(SOURCE_FILE), RECORD_KEY = upper(RECORD_KEY), RECORD_PAYLOAD = upper(RECORD_PAYLOAD);
UPDATE retail_insights.metadata.error_notification SET SUBJECT = upper(SUBJECT), MESSAGE = upper(MESSAGE), RECIPIENTS = transform(RECIPIENTS, r -> upper(r));
UPDATE retail_insights.metadata.batch_log SET EXECUTED_BY = upper(EXECUTED_BY) WHERE EXECUTED_BY <> upper(EXECUTED_BY);
UPDATE retail_insights.metadata.delivery_log SET S3_KEYS = transform(S3_KEYS, k -> upper(k));
UPDATE retail_insights.metadata.dq_rules SET DESCRIPTION = upper(DESCRIPTION) WHERE DESCRIPTION <> upper(DESCRIPTION);
UPDATE retail_insights.metadata.dq_results SET EXPECTED_VALUE = upper(EXPECTED_VALUE), ACTUAL_VALUE = upper(ACTUAL_VALUE), FAILED_SAMPLE = upper(FAILED_SAMPLE), SOURCE_FILE = upper(SOURCE_FILE), MESSAGE = upper(MESSAGE);
UPDATE retail_insights.metadata.dq_logs SET MESSAGE = upper(MESSAGE) WHERE MESSAGE <> upper(MESSAGE);
UPDATE retail_insights.metadata.silver_quarantine SET REASONS = upper(REASONS), BUSINESS_KEY = upper(BUSINESS_KEY);
