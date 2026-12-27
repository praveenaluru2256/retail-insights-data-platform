-- =============================================================
-- Stage table DDL: retail_insights.stage_salesforce_mc.promotions
-- Loaded by: notebooks/stage/stage_salesforce_mc/promotions.py -> get_increment_stage(df, 'promotions')
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Config   : metadata.object_config WHERE object_name = 'promotions' (source system, format, delta column)
-- Layout   : 11 LH columns first, then 12 business columns (STRING, as delivered, UPPER CASE)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (e.g. a new source
--            column: ALTER TABLE ... ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.stage_salesforce_mc.promotions (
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
  `PROMOTION_ID` STRING COMMENT 'Business column (as delivered)',
  `PROMOTION_NAME` STRING COMMENT 'Business column (as delivered)',
  `PROMOTION_TYPE` STRING COMMENT 'Business column (as delivered)',
  `DISCOUNT_PCT` STRING COMMENT 'Business column (as delivered)',
  `APPLIES_TO_CATEGORY` STRING COMMENT 'Business column (as delivered)',
  `START_DATE` STRING COMMENT 'Business column (as delivered)',
  `END_DATE` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `IS_DELETED` STRING COMMENT 'true = the record was deleted in the source (delivered once, as its last image); false otherwise -> LH_DELETE_FLAG',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: promotions from SALESFORCE_MC, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'promotions', 'retail_insights.source_system' = 'SALESFORCE_MC', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules  (21 rules: HEADER 3, COLUMN 7, ROW 5, TABLE 3, RECONCILIATION 3;
-- 13 ERROR, 8 WARN). Run once after the metadata tables exist (sql/metadata/01_create_metadata_tables.sql), and again after
-- changing a rule: this block is the full stage rule set of 'promotions' (a rule removed here is deleted; is_active set by hand is kept).
-- Checked by notebooks/stage/stage_salesforce_mc/promotions.py (tests/schema, tests/validation) -> metadata.dq_results.
-- severity: ERROR fails the stage task after the results are saved (loaded rows stay in stage); WARN is logged only.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'promotions' AS object_name, 'retail_insights.stage_salesforce_mc.promotions' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    -- HEADER
    ('promotions.file_name_pattern', 'HEADER', 'file_name_pattern', NULL, NULL, NULL, NULL, '^promotions(_[0-9]{8})?[.]json$', NULL, 'ERROR', 'file name is promotions_<YYYYMMDD>.json with a real date'),
    ('promotions.not_empty', 'HEADER', 'not_empty', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file has bytes and a header (header only = no changes, passes)'),
    ('promotions.header_match', 'HEADER', 'header_match', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'file columns = the business columns of the table (none missing, extra or duplicated)'),
    -- COLUMN
    ('promotions.not_null.PROMOTION_ID', 'COLUMN', 'not_null', 'PROMOTION_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'PROMOTION_ID is not null or blank (business key)'),
    ('promotions.not_null.LASTMODIFIEDDATE', 'COLUMN', 'not_null', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'LASTMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('promotions.not_null.SYSTEMMODIFIEDDATE', 'COLUMN', 'not_null', 'SYSTEMMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is not null or blank (delta column candidate)'),
    ('promotions.accepted_values.IS_DELETED', 'COLUMN', 'accepted_values', 'IS_DELETED', array('true', 'false'), NULL, NULL, NULL, NULL, 'ERROR', 'IS_DELETED is one of the accepted values (true = deleted in the source; bronze soft-deletes it)'),
    ('promotions.unique.PROMOTION_ID_LASTMODIFIEDDATE', 'COLUMN', 'unique', 'PROMOTION_ID,LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per PROMOTION_ID and LASTMODIFIEDDATE (the same version is never loaded twice)'),
    ('promotions.accepted_values.PROMOTION_TYPE', 'COLUMN', 'accepted_values', 'PROMOTION_TYPE', array('PERCENT_OFF', 'FLAT_OFF', 'BOGO'), NULL, NULL, NULL, NULL, 'WARN', 'PROMOTION_TYPE is one of the accepted values'),
    ('promotions.accepted_values.IS_ACTIVE', 'COLUMN', 'accepted_values', 'IS_ACTIVE', array('True', 'False', 'true', 'false'), NULL, NULL, NULL, NULL, 'WARN', 'IS_ACTIVE is one of the accepted values'),
    -- ROW
    ('promotions.expression.lastmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(LASTMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'LASTMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('promotions.expression.systemmodifieddate_is_timestamp', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) IS NOT NULL', NULL, 'ERROR', 'SYSTEMMODIFIEDDATE is a valid timestamp (it can be the delta column)'),
    ('promotions.expression.systemmodified_before_lastmodified', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_to_timestamp(SYSTEMMODIFIEDDATE) <= try_to_timestamp(LASTMODIFIEDDATE)', NULL, 'WARN', 'SYSTEMMODIFIEDDATE is not later than LASTMODIFIEDDATE'),
    ('promotions.expression.end_date_after_start_date', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_cast(END_DATE AS DATE) >= try_cast(START_DATE AS DATE)', NULL, 'WARN', 'END_DATE is not before START_DATE (dirty rows are cleaned in Silver)'),
    ('promotions.expression.discount_pct_range', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'try_cast(DISCOUNT_PCT AS DOUBLE) BETWEEN 0 AND 100', NULL, 'WARN', 'DISCOUNT_PCT between 0 and 100'),
    -- TABLE
    ('promotions.row_count', 'TABLE', 'row_count', NULL, NULL, NULL, NULL, NULL, 1, 'WARN', 'the run loaded at least 1 row'),
    ('promotions.row_count_change', 'TABLE', 'row_count_change', NULL, NULL, NULL, NULL, NULL, 0.8, 'WARN', 'rows loaded are within 80% of the average of the last 7 batches (baseline left out)'),
    ('promotions.freshness', 'TABLE', 'freshness', 'LASTMODIFIEDDATE', NULL, NULL, NULL, NULL, 48, 'WARN', 'newest LASTMODIFIEDDATE is at most 48 h older than the end of the delivery date in the file name'),
    -- RECONCILIATION
    ('promotions.source_to_stage', 'RECONCILIATION', 'source_to_stage', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: source rows newer than the watermark = rows in stage for the file = rows loaded'),
    ('promotions.stage_to_source', 'RECONCILIATION', 'stage_to_source', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'per file: the archived file exists, has the rows read, and every stage row points to a file row'),
    ('promotions.total_records', 'RECONCILIATION', 'total_records', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'whole table: stage rows per batch and file = source rows recorded by source_to_stage in dq_results, totals match')
  AS v(rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description)
) AS s
ON t.rule_id = s.rule_id
WHEN MATCHED THEN UPDATE SET
  object_name = s.object_name, target_table = s.target_table, rule_group = s.rule_group, rule_type = s.rule_type,
  column_name = s.column_name, accepted_values = s.accepted_values, ref_table = s.ref_table, ref_column = s.ref_column,
  expression = s.expression, threshold = s.threshold, severity = s.severity, description = s.description,
  updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (rule_id, object_name, target_table, rule_group, rule_type, column_name, accepted_values,
  ref_table, ref_column, expression, threshold, severity, is_active, description, created_at, updated_at)
VALUES (s.rule_id, s.object_name, s.target_table, s.rule_group, s.rule_type, s.column_name, s.accepted_values,
  s.ref_table, s.ref_column, s.expression, s.threshold, s.severity, true, s.description, current_timestamp(), current_timestamp())
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'promotions' AND t.target_table = 'retail_insights.stage_salesforce_mc.promotions' THEN DELETE;
