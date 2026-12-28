-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Stage table DDL: retail_insights.stage_sap_ariba.suppliers
-- Loaded by: notebooks/stage/stage_sap_ariba/suppliers.py -> get_increment_stage(df, 'suppliers')
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Config   : metadata.object_config WHERE object_name = 'SUPPLIERS' (source system, format, delta column)
-- Layout   : 11 LH columns first, then 13 business columns (STRING, as delivered, UPPER CASE)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (e.g. a new source
--            column: ALTER TABLE ... ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.stage_sap_ariba.suppliers (
  `LH_ROW_ID` BIGINT COMMENT 'Record sequence number 1, 2, 3 ... unique within the table; continues across batches',
  `LH_BATCH_ID` INT COMMENT '5-digit batch number of the run that loaded the row (10001, 10002, ...); see metadata.batch_log',
  `LH_SOURCE_ROW_NUM` BIGINT COMMENT 'Row number inside the source file (1 = first data row)',
  `LH_SOURCE_SYSTEM` STRING COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA',
  `LH_SOURCE_FILE_NAME` STRING COMMENT 'Source feed (object) the row came from, e.g. customers, products, orders',
  `LH_SRC_CHANGE_DTS` TIMESTAMP COMMENT 'When the record changed in the source (cdc_ts, else updated_at)',
  `LH_DELETE_FLAG` BOOLEAN COMMENT 'false by default; true when the source deleted the record',
  `LH_DELIVERY_MODE` STRING COMMENT 'Delivery mode of the table: INCREMENTAL (every delivery is incremental; the first is the baseline)',
  `LH_SOURCE_FILE_PATH` STRING COMMENT 'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as dq_results.source_file)',
  `LH_LOAD_DATE` DATE COMMENT 'Processing date of the delivery (the YYYY/MM/DD of its archive folder)',
  `LH_LOADED_DTS` TIMESTAMP COMMENT 'Current timestamp when the row was loaded into Stage',
  `SUPPLIER_ID` STRING COMMENT 'Business column (as delivered)',
  `SUPPLIER_NAME` STRING COMMENT 'Business column (as delivered)',
  `CONTACT_EMAIL` STRING COMMENT 'Business column (as delivered)',
  `PHONE` STRING COMMENT 'Business column (as delivered)',
  `COUNTRY` STRING COMMENT 'Business column (as delivered)',
  `CITY` STRING COMMENT 'Business column (as delivered)',
  `LEAD_TIME_DAYS` STRING COMMENT 'Business column (as delivered)',
  `RATING` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `IS_DELETED` STRING COMMENT 'true = the record was deleted in the source (delivered once, as its last image); false otherwise -> LH_DELETE_FLAG',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: suppliers from SAP_ARIBA, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'suppliers', 'retail_insights.source_system' = 'SAP_ARIBA', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules  (23 rules: HEADER 4, COLUMN 9, ROW 4, TABLE 3, RECONCILIATION 3;
-- 13 ERROR, 10 WARN). Run once after the metadata tables exist (sql/metadata/01_create_metadata_tables.sql), and again after
-- changing a rule: this block is the full stage rule set of 'suppliers' (a rule removed here is deleted; is_active set by hand is kept).
-- Checked by notebooks/stage/stage_sap_ariba/suppliers.py (tests/schema, tests/validation) -> metadata.dq_results.
-- severity: ERROR fails the stage task after the results are saved (loaded rows stay in stage); WARN is logged only.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'SUPPLIERS' AS OBJECT_NAME, 'RETAIL_INSIGHTS.STAGE_SAP_ARIBA.SUPPLIERS' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    -- HEADER
    ('suppliers.file_name_pattern', 'HEADER', 'file_name_pattern', NULL, NULL, NULL, NULL, '^suppliers(_[0-9]{8})?[.]csv$', NULL, 'ERROR', 'file name is suppliers_<YYYYMMDD>.csv with a real date'),
    ('suppliers.not_empty', 'HEADER', 'not_empty', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file has bytes and a header (header only = no changes, passes)'),
    ('suppliers.header_match', 'HEADER', 'header_match', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file columns = the business columns of the table (none missing, extra or duplicated)'),
    ('suppliers.header_order', 'HEADER', 'header_order', NULL, NULL, NULL, NULL, NULL, NULL, 'WARN', 'csv columns are in the column order of the table'),
    -- COLUMN
    ('suppliers.not_null.SUPPLIER_ID', 'COLUMN', 'not_null', 'SUPPLIER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'SUPPLIER_ID is not null or blank (business key)'),
    ('suppliers.not_null.LASTMODIFIEDDATE', 'COLUMN', 'not_null', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'LASTMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('suppliers.not_null.SYSTEMMODIFIEDDATE', 'COLUMN', 'not_null', 'SYSTEMMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('suppliers.accepted_values.IS_DELETED', 'COLUMN', 'accepted_values', 'IS_DELETED', array('true', 'false'), NULL, NULL, NULL, NULL, 'ERROR', 'IS_DELETED is one of the accepted values (true = deleted in the source; bronze soft-deletes it)'),
    ('suppliers.unique.SUPPLIER_ID_LASTMODIFIEDDATE', 'COLUMN', 'unique', 'SUPPLIER_ID,LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per SUPPLIER_ID and LASTMODIFIEDDATE (the same version is never loaded twice)'),
    ('suppliers.not_null.SUPPLIER_NAME', 'COLUMN', 'not_null', 'SUPPLIER_NAME', NULL, NULL, NULL, NULL, NULL, 'WARN', 'SUPPLIER_NAME is not null or blank'),
    ('suppliers.not_null.CONTACT_EMAIL', 'COLUMN', 'not_null', 'CONTACT_EMAIL', NULL, NULL, NULL, NULL, NULL, 'WARN', 'CONTACT_EMAIL is not null or blank (dirty rows are cleaned in Silver)'),
    ('suppliers.accepted_values.COUNTRY', 'COLUMN', 'accepted_values', 'COUNTRY', array('USA', 'China', 'Mexico', 'Vietnam', 'India', 'Canada'), NULL, NULL, NULL, NULL, 'WARN', 'COUNTRY is one of the accepted values'),
    ('suppliers.accepted_values.IS_ACTIVE', 'COLUMN', 'accepted_values', 'IS_ACTIVE', array('True', 'False', 'true', 'false'), NULL, NULL, NULL, NULL, 'WARN', 'IS_ACTIVE is one of the accepted values'),
    -- ROW
    ('suppliers.expression.lastmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(LASTMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'LASTMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('suppliers.expression.systemmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('suppliers.expression.systemmodified_before_lastmodified', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) <= try_to_timestamp(LASTMODIFIEDDATE)', NULL, 'WARN', 'SYSTEMMODIFIEDDATE is not later than LASTMODIFIEDDATE'),
    ('suppliers.expression.lead_time_days_positive', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_cast(LEAD_TIME_DAYS AS INT) > 0', NULL, 'WARN', 'LEAD_TIME_DAYS > 0'),
    -- TABLE
    ('suppliers.row_count', 'TABLE', 'row_count', NULL, NULL, NULL, NULL, NULL, 1, 'WARN', 'the run loaded at least 1 row'),
    ('suppliers.row_count_change', 'TABLE', 'row_count_change', NULL, NULL, NULL, NULL, NULL, 0.8, 'WARN', 'rows loaded are within 80% of the average of the last 7 batches (baseline left out)'),
    ('suppliers.freshness', 'TABLE', 'freshness', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, 48, 'WARN', 'newest LASTMODIFIEDDATE is at most 48 h older than the end of the delivery date in the file name'),
    -- RECONCILIATION
    ('suppliers.source_to_stage', 'RECONCILIATION', 'source_to_stage', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: source rows newer than the watermark = rows in stage for the file = rows loaded'),
    ('suppliers.stage_to_source', 'RECONCILIATION', 'stage_to_source', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: the archived file exists, has the rows read, and every stage row points to a file row'),
    ('suppliers.total_records', 'RECONCILIATION', 'total_records', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'whole table: stage rows per batch and file = source rows recorded by source_to_stage in dq_results, totals match')
  AS v(rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description)
) AS s
ON t.RULE_ID = s.RULE_ID
WHEN MATCHED THEN UPDATE SET
  OBJECT_NAME = s.OBJECT_NAME, TARGET_TABLE = s.TARGET_TABLE, RULE_GROUP = s.RULE_GROUP, RULE_TYPE = s.RULE_TYPE,
  COLUMN_NAME = s.COLUMN_NAME, ACCEPTED_VALUES = s.ACCEPTED_VALUES, REF_TABLE = s.REF_TABLE, REF_COLUMN = s.REF_COLUMN,
  EXPRESSION = s.EXPRESSION, THRESHOLD = s.THRESHOLD, SEVERITY = s.SEVERITY, DESCRIPTION = s.DESCRIPTION,
  UPDATED_AT = current_timestamp()
WHEN NOT MATCHED THEN INSERT (RULE_ID, OBJECT_NAME, TARGET_TABLE, RULE_GROUP, RULE_TYPE, COLUMN_NAME, ACCEPTED_VALUES,
  REF_TABLE, REF_COLUMN, EXPRESSION, THRESHOLD, SEVERITY, IS_ACTIVE, DESCRIPTION, CREATED_AT, UPDATED_AT)
VALUES (s.RULE_ID, s.OBJECT_NAME, s.TARGET_TABLE, s.RULE_GROUP, s.RULE_TYPE, s.COLUMN_NAME, s.ACCEPTED_VALUES,
  s.REF_TABLE, s.REF_COLUMN, s.EXPRESSION, s.THRESHOLD, s.SEVERITY, true, s.DESCRIPTION, current_timestamp(), current_timestamp())
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'SUPPLIERS' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.STAGE_SAP_ARIBA.SUPPLIERS' THEN DELETE;
