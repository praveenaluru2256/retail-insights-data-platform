-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- upgrade/2026_12_28_upper_case_1_backup.sql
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

-- 1. Back up every metadata table (stops here if a backup already exists: nothing is dropped twice)

CREATE TABLE retail_insights.metadata.bak_object_config AS SELECT * FROM retail_insights.metadata.object_config;
CREATE TABLE retail_insights.metadata.bak_object_state AS SELECT * FROM retail_insights.metadata.object_state;
CREATE TABLE retail_insights.metadata.bak_execution_log AS SELECT * FROM retail_insights.metadata.execution_log;
CREATE TABLE retail_insights.metadata.bak_execution_error AS SELECT * FROM retail_insights.metadata.execution_error;
CREATE TABLE retail_insights.metadata.bak_error_notification AS SELECT * FROM retail_insights.metadata.error_notification;
CREATE TABLE retail_insights.metadata.bak_batch_log AS SELECT * FROM retail_insights.metadata.batch_log;
CREATE TABLE retail_insights.metadata.bak_delivery_log AS SELECT * FROM retail_insights.metadata.delivery_log;
CREATE TABLE retail_insights.metadata.bak_dq_rules AS SELECT * FROM retail_insights.metadata.dq_rules;
CREATE TABLE retail_insights.metadata.bak_dq_results AS SELECT * FROM retail_insights.metadata.dq_results;
CREATE TABLE retail_insights.metadata.bak_dq_logs AS SELECT * FROM retail_insights.metadata.dq_logs;
CREATE TABLE retail_insights.metadata.bak_silver_quarantine AS SELECT * FROM retail_insights.metadata.silver_quarantine;

-- 2. Drop the tables, children before parents (foreign keys)
DROP TABLE retail_insights.metadata.dq_results;
DROP TABLE retail_insights.metadata.dq_logs;
DROP TABLE retail_insights.metadata.silver_quarantine;
DROP TABLE retail_insights.metadata.error_notification;
DROP TABLE retail_insights.metadata.execution_error;
DROP TABLE retail_insights.metadata.execution_log;
DROP TABLE retail_insights.metadata.object_state;
DROP TABLE retail_insights.metadata.batch_log;
DROP TABLE retail_insights.metadata.delivery_log;
DROP TABLE retail_insights.metadata.dq_rules;
DROP TABLE retail_insights.metadata.object_config;

-- Next: run sql/metadata/01_create_metadata_tables.sql, then upgrade/2026_12_28_upper_case_2_restore.sql
