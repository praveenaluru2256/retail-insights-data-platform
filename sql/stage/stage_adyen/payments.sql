-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Stage table DDL: retail_insights.stage_adyen.payments
-- Loaded by: notebooks/stage/stage_adyen/payments.py -> get_increment_stage(df, 'payments')
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Config   : metadata.object_config WHERE object_name = 'PAYMENTS' (source system, format, delta column)
-- Layout   : 11 LH columns first, then 11 business columns (STRING, as delivered, UPPER CASE)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (e.g. a new source
--            column: ALTER TABLE ... ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.stage_adyen.payments (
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
  `PAYMENT_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_ID` STRING COMMENT 'Business column (as delivered)',
  `PAYMENT_TS` STRING COMMENT 'Business column (as delivered)',
  `PAYMENT_METHOD` STRING COMMENT 'Business column (as delivered)',
  `PAYMENT_STATUS` STRING COMMENT 'Business column (as delivered)',
  `AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `CURRENCY` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `IS_DELETED` STRING COMMENT 'true = the record was deleted in the source (delivered once, as its last image); false otherwise -> LH_DELETE_FLAG',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: payments from ADYEN, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'payments', 'retail_insights.source_system' = 'ADYEN', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules  (25 rules: HEADER 4, COLUMN 10, ROW 4, TABLE 3, RECONCILIATION 4;
-- 16 ERROR, 9 WARN). Run once after the metadata tables exist (sql/metadata/01_create_metadata_tables.sql), and again after
-- changing a rule: this block is the full stage rule set of 'payments' (a rule removed here is deleted; is_active set by hand is kept).
-- Checked by notebooks/stage/stage_adyen/payments.py (tests/schema, tests/validation) -> metadata.dq_results.
-- severity: ERROR fails the stage task after the results are saved (loaded rows stay in stage); WARN is logged only.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'PAYMENTS' AS OBJECT_NAME, 'RETAIL_INSIGHTS.STAGE_ADYEN.PAYMENTS' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    -- HEADER
    ('payments.file_name_pattern', 'HEADER', 'file_name_pattern', NULL, NULL, NULL, NULL, '^payments(_[0-9]{8})?[.]csv$', NULL, 'ERROR', 'file name is payments_<YYYYMMDD>.csv with a real date'),
    ('payments.not_empty', 'HEADER', 'not_empty', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file has bytes and a header (header only = no changes, passes)'),
    ('payments.header_match', 'HEADER', 'header_match', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file columns = the business columns of the table (none missing, extra or duplicated)'),
    ('payments.header_order', 'HEADER', 'header_order', NULL, NULL, NULL, NULL, NULL, NULL, 'WARN', 'csv columns are in the column order of the table'),
    -- COLUMN
    ('payments.not_null.PAYMENT_ID', 'COLUMN', 'not_null', 'PAYMENT_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'PAYMENT_ID is not null or blank (business key)'),
    ('payments.not_null.LASTMODIFIEDDATE', 'COLUMN', 'not_null', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'LASTMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('payments.not_null.SYSTEMMODIFIEDDATE', 'COLUMN', 'not_null', 'SYSTEMMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('payments.accepted_values.IS_DELETED', 'COLUMN', 'accepted_values', 'IS_DELETED', array('true', 'false'), NULL, NULL, NULL, NULL, 'ERROR', 'IS_DELETED is one of the accepted values (true = deleted in the source; bronze soft-deletes it)'),
    ('payments.unique.PAYMENT_ID_LASTMODIFIEDDATE', 'COLUMN', 'unique', 'PAYMENT_ID,LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per PAYMENT_ID and LASTMODIFIEDDATE (the same version is never loaded twice)'),
    ('payments.not_null.ORDER_ID', 'COLUMN', 'not_null', 'ORDER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'ORDER_ID is not null or blank'),
    ('payments.relationships.ORDER_ID', 'COLUMN', 'relationships', 'ORDER_ID', NULL, 'retail_insights.stage_oracle_xstore.orders', 'ORDER_ID', NULL, NULL, 'ERROR', 'every ORDER_ID exists in orders.ORDER_ID'),
    ('payments.accepted_values.PAYMENT_METHOD', 'COLUMN', 'accepted_values', 'PAYMENT_METHOD', array('CARD', 'APPLE_PAY', 'PAYPAL', 'CASH', 'GIFT_CARD'), NULL, NULL, NULL, NULL, 'WARN', 'PAYMENT_METHOD is one of the accepted values (dirty rows are cleaned in Silver)'),
    ('payments.accepted_values.PAYMENT_STATUS', 'COLUMN', 'accepted_values', 'PAYMENT_STATUS', array('PENDING', 'COMPLETED', 'REFUNDED'), NULL, NULL, NULL, NULL, 'WARN', 'PAYMENT_STATUS is one of the accepted values'),
    ('payments.accepted_values.CURRENCY', 'COLUMN', 'accepted_values', 'CURRENCY', array('USD'), NULL, NULL, NULL, NULL, 'WARN', 'CURRENCY is one of the accepted values'),
    -- ROW
    ('payments.expression.lastmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(LASTMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'LASTMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('payments.expression.systemmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('payments.expression.systemmodified_before_lastmodified', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) <= try_to_timestamp(LASTMODIFIEDDATE)', NULL, 'WARN', 'SYSTEMMODIFIEDDATE is not later than LASTMODIFIEDDATE'),
    ('payments.expression.amount_not_negative', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_cast(AMOUNT AS DOUBLE) >= 0', NULL, 'WARN', 'AMOUNT >= 0 (dirty rows are cleaned in Silver)'),
    -- TABLE
    ('payments.row_count', 'TABLE', 'row_count', NULL, NULL, NULL, NULL, NULL, 1, 'WARN', 'the run loaded at least 1 row'),
    ('payments.row_count_change', 'TABLE', 'row_count_change', NULL, NULL, NULL, NULL, NULL, 0.8, 'WARN', 'rows loaded are within 80% of the average of the last 7 batches (baseline left out)'),
    ('payments.freshness', 'TABLE', 'freshness', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, 48, 'WARN', 'newest LASTMODIFIEDDATE is at most 48 h older than the end of the delivery date in the file name'),
    -- RECONCILIATION
    ('payments.source_to_stage', 'RECONCILIATION', 'source_to_stage', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: source rows newer than the watermark = rows in stage for the file = rows loaded'),
    ('payments.stage_to_source', 'RECONCILIATION', 'stage_to_source', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: the archived file exists, has the rows read, and every stage row points to a file row'),
    ('payments.total_records', 'RECONCILIATION', 'total_records', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'whole table: stage rows per batch and file = source rows recorded by source_to_stage in dq_results, totals match'),
    ('payments.sum_match.AMOUNT', 'RECONCILIATION', 'sum_match', 'AMOUNT', NULL, NULL, NULL, NULL, 0.01, 'ERROR', 'SUM(AMOUNT) of the new source rows = SUM(AMOUNT) in stage for the file')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'PAYMENTS' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.STAGE_ADYEN.PAYMENTS' THEN DELETE;
