-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Stage table DDL: retail_insights.stage_oracle_xstore.orders
-- Loaded by: notebooks/stage/stage_oracle_xstore/orders.py -> get_increment_stage(df, 'orders')
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Config   : metadata.object_config WHERE object_name = 'ORDERS' (source system, format, delta column)
-- Layout   : 11 LH columns first, then 16 business columns (STRING, as delivered, UPPER CASE)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (e.g. a new source
--            column: ALTER TABLE ... ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.stage_oracle_xstore.orders (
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
  `ORDER_ID` STRING COMMENT 'Business column (as delivered)',
  `CUSTOMER_ID` STRING COMMENT 'Business column (as delivered)',
  `STORE_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_TS` STRING COMMENT 'Business column (as delivered)',
  `CHANNEL` STRING COMMENT 'Business column (as delivered)',
  `ORDER_STATUS` STRING COMMENT 'Business column (as delivered)',
  `PROMOTION_ID` STRING COMMENT 'Business column (as delivered)',
  `SUBTOTAL_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `DISCOUNT_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `TAX_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `TOTAL_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `CURRENCY` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `IS_DELETED` STRING COMMENT 'true = the record was deleted in the source (delivered once, as its last image); false otherwise -> LH_DELETE_FLAG',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: orders from ORACLE_XSTORE, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'orders', 'retail_insights.source_system' = 'ORACLE_XSTORE', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules  (27 rules: HEADER 3, COLUMN 13, ROW 4, TABLE 3, RECONCILIATION 4;
-- 18 ERROR, 9 WARN). Run once after the metadata tables exist (sql/metadata/01_create_metadata_tables.sql), and again after
-- changing a rule: this block is the full stage rule set of 'orders' (a rule removed here is deleted; is_active set by hand is kept).
-- Checked by notebooks/stage/stage_oracle_xstore/orders.py (tests/schema, tests/validation) -> metadata.dq_results.
-- severity: ERROR fails the stage task after the results are saved (loaded rows stay in stage); WARN is logged only.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'ORDERS' AS OBJECT_NAME, 'RETAIL_INSIGHTS.STAGE_ORACLE_XSTORE.ORDERS' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    -- HEADER
    ('orders.file_name_pattern', 'HEADER', 'file_name_pattern', NULL, NULL, NULL, NULL, '^orders(_[0-9]{8})?[.]parquet$', NULL, 'ERROR', 'file name is orders_<YYYYMMDD>.parquet with a real date'),
    ('orders.not_empty', 'HEADER', 'not_empty', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file has bytes and a header (header only = no changes, passes)'),
    ('orders.header_match', 'HEADER', 'header_match', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file columns = the business columns of the table (none missing, extra or duplicated)'),
    -- COLUMN
    ('orders.not_null.ORDER_ID', 'COLUMN', 'not_null', 'ORDER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'ORDER_ID is not null or blank (business key)'),
    ('orders.not_null.LASTMODIFIEDDATE', 'COLUMN', 'not_null', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'LASTMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('orders.not_null.SYSTEMMODIFIEDDATE', 'COLUMN', 'not_null', 'SYSTEMMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('orders.accepted_values.IS_DELETED', 'COLUMN', 'accepted_values', 'IS_DELETED', array('true', 'false'), NULL, NULL, NULL, NULL, 'ERROR', 'IS_DELETED is one of the accepted values (true = deleted in the source; bronze soft-deletes it)'),
    ('orders.unique.ORDER_ID_LASTMODIFIEDDATE', 'COLUMN', 'unique', 'ORDER_ID,LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per ORDER_ID and LASTMODIFIEDDATE (the same version is never loaded twice)'),
    ('orders.not_null.CUSTOMER_ID', 'COLUMN', 'not_null', 'CUSTOMER_ID', NULL, NULL, NULL, NULL, NULL, 'WARN', 'CUSTOMER_ID is not null or blank (dirty rows are cleaned in Silver)'),
    ('orders.not_null.STORE_ID', 'COLUMN', 'not_null', 'STORE_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'STORE_ID is not null or blank'),
    ('orders.relationships.CUSTOMER_ID', 'COLUMN', 'relationships', 'CUSTOMER_ID', NULL, 'retail_insights.stage_salesforce.customers', 'CUSTOMER_ID', NULL, NULL, 'ERROR', 'every CUSTOMER_ID exists in customers.CUSTOMER_ID'),
    ('orders.relationships.STORE_ID', 'COLUMN', 'relationships', 'STORE_ID', NULL, 'retail_insights.stage_workday.stores', 'STORE_ID', NULL, NULL, 'ERROR', 'every STORE_ID exists in stores.STORE_ID'),
    ('orders.relationships.PROMOTION_ID', 'COLUMN', 'relationships', 'PROMOTION_ID', NULL, 'retail_insights.stage_salesforce_mc.promotions', 'PROMOTION_ID', NULL, NULL, 'ERROR', 'every PROMOTION_ID exists in promotions.PROMOTION_ID'),
    ('orders.accepted_values.CHANNEL', 'COLUMN', 'accepted_values', 'CHANNEL', array('STORE', 'ONLINE', 'MOBILE'), NULL, NULL, NULL, NULL, 'WARN', 'CHANNEL is one of the accepted values'),
    ('orders.accepted_values.ORDER_STATUS', 'COLUMN', 'accepted_values', 'ORDER_STATUS', array('PLACED', 'SHIPPED', 'DELIVERED', 'COMPLETED', 'CANCELLED'), NULL, NULL, NULL, NULL, 'WARN', 'ORDER_STATUS is one of the accepted values'),
    ('orders.accepted_values.CURRENCY', 'COLUMN', 'accepted_values', 'CURRENCY', array('USD'), NULL, NULL, NULL, NULL, 'WARN', 'CURRENCY is one of the accepted values'),
    -- ROW
    ('orders.expression.lastmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(LASTMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'LASTMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('orders.expression.systemmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('orders.expression.systemmodified_before_lastmodified', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) <= try_to_timestamp(LASTMODIFIEDDATE)', NULL, 'WARN', 'SYSTEMMODIFIEDDATE is not later than LASTMODIFIEDDATE'),
    ('orders.expression.total_amount_adds_up', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'abs(try_cast(TOTAL_AMOUNT AS DOUBLE) - (try_cast(SUBTOTAL_AMOUNT AS DOUBLE) - try_cast(DISCOUNT_AMOUNT AS DOUBLE) + try_cast(TAX_AMOUNT AS DOUBLE))) <= 0.01', NULL, 'WARN', 'TOTAL_AMOUNT = SUBTOTAL_AMOUNT - DISCOUNT_AMOUNT + TAX_AMOUNT'),
    -- TABLE
    ('orders.row_count', 'TABLE', 'row_count', NULL, NULL, NULL, NULL, NULL, 1, 'WARN', 'the run loaded at least 1 row'),
    ('orders.row_count_change', 'TABLE', 'row_count_change', NULL, NULL, NULL, NULL, NULL, 0.8, 'WARN', 'rows loaded are within 80% of the average of the last 7 batches (baseline left out)'),
    ('orders.freshness', 'TABLE', 'freshness', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, 48, 'WARN', 'newest LASTMODIFIEDDATE is at most 48 h older than the end of the delivery date in the file name'),
    -- RECONCILIATION
    ('orders.source_to_stage', 'RECONCILIATION', 'source_to_stage', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: source rows newer than the watermark = rows in stage for the file = rows loaded'),
    ('orders.stage_to_source', 'RECONCILIATION', 'stage_to_source', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: the archived file exists, has the rows read, and every stage row points to a file row'),
    ('orders.total_records', 'RECONCILIATION', 'total_records', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'whole table: stage rows per batch and file = source rows recorded by source_to_stage in dq_results, totals match'),
    ('orders.sum_match.TOTAL_AMOUNT', 'RECONCILIATION', 'sum_match', 'TOTAL_AMOUNT', NULL, NULL, NULL, NULL, 0.01, 'ERROR', 'SUM(TOTAL_AMOUNT) of the new source rows = SUM(TOTAL_AMOUNT) in stage for the file')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'ORDERS' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.STAGE_ORACLE_XSTORE.ORDERS' THEN DELETE;
