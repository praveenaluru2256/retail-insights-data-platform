-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Bronze table DDL: retail_insights.bronze_salesforce.customers
-- Loaded by: notebooks/bronze/bronze_salesforce/customers.py -> get_increment_bronze(...) from retail_insights.stage_salesforce.customers
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Grain    : one row per business key (CUSTOMER_ID) - the latest version; deletes are soft (LH_IS_DELETED)
-- Load     : MERGE per stage batch: stage LH_BATCH_ID > object_state.watermark (layer BRONZE), oldest first;
--            watermark = the last stage LH_BATCH_ID merged; config in metadata.object_config (layer BRONZE)
-- Hashes   : LH_KEY_HASH = md5 of the business key, LH_ROW_HASH = md5 of the business columns; LH_ROW_ID = record sequence
-- Layout   : 18 LH columns first, then 17 business columns (STRING, as in stage)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (a new stage column:
--            ALTER TABLE retail_insights.bronze_salesforce.customers ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- Change Data Feed is on, so silver can read only the rows bronze changed.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.bronze_salesforce.customers (
  `LH_ROW_ID` BIGINT NOT NULL COMMENT 'Record sequence number 1, 2, 3 ... unique within the table; given when the key is first inserted and kept on every update',
  `LH_KEY_HASH` STRING NOT NULL COMMENT 'MD5 of the business key value(s) joined with | (customers: md5 of the CUSTOMER_ID value)',
  `LH_ROW_HASH` STRING NOT NULL COMMENT 'MD5 of all business columns joined with || : changes when any business value changes',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the bronze run that last changed the row (metadata.batch_log)',
  `LH_STAGE_BATCH_ID` INT COMMENT 'Stage LH_BATCH_ID of the version held',
  `LH_STAGE_ROW_ID` BIGINT COMMENT 'Stage LH_ROW_ID of the version held (lineage back to the stage row)',
  `LH_SOURCE_SYSTEM` STRING COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA',
  `LH_SOURCE_FILE_NAME` STRING COMMENT 'Source feed (object), e.g. customers',
  `LH_SOURCE_FILE_PATH` STRING COMMENT 'Archive path of the delivery the version came from (stage LH_SOURCE_FILE_PATH)',
  `LH_SRC_CHANGE_DTS` TIMESTAMP COMMENT 'When the record changed in the source (stage LH_SRC_CHANGE_DTS)',
  `LH_DELTA_MS` BIGINT COMMENT 'Version: the source delta column (object_config STAGE delta_column) in epoch milliseconds',
  `LH_OPERATION_CHANGE` STRING COMMENT 'Last change applied by the MERGE: INSERT | UPDATE | DELETE',
  `LH_IS_DELETED` BOOLEAN COMMENT 'true = deleted in the source (soft delete: the row is kept)',
  `LH_IS_ACTIVE` BOOLEAN COMMENT 'true = not deleted and the business IS_ACTIVE (when the table has one) is not false',
  `LH_IS_CURRENT` BOOLEAN COMMENT 'true = the row holds the current version of the key (always true in bronze: one row per key; silver SCD2 keeps history rows with false)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the key was first inserted into bronze',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed by a MERGE',
  `LH_DELETED_DTS` TIMESTAMP COMMENT 'When the source delete was applied (NULL while the key exists)',
  `CUSTOMER_ID` STRING NOT NULL COMMENT 'Business column (as delivered)',
  `FIRST_NAME` STRING COMMENT 'Business column (as delivered)',
  `LAST_NAME` STRING COMMENT 'Business column (as delivered)',
  `EMAIL` STRING COMMENT 'Business column (as delivered)',
  `PHONE` STRING COMMENT 'Business column (as delivered)',
  `GENDER` STRING COMMENT 'Business column (as delivered)',
  `DATE_OF_BIRTH` STRING COMMENT 'Business column (as delivered)',
  `ADDRESS_LINE` STRING COMMENT 'Business column (as delivered)',
  `CITY` STRING COMMENT 'Business column (as delivered)',
  `STATE` STRING COMMENT 'Business column (as delivered)',
  `ZIP_CODE` STRING COMMENT 'Business column (as delivered)',
  `SIGNUP_DATE` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `IS_DELETED` STRING COMMENT 'true = the record was deleted in the source (delivered once, as its last image); false otherwise -> LH_DELETE_FLAG',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)',
  CONSTRAINT pk_bronze_customers PRIMARY KEY (CUSTOMER_ID)
)
CLUSTER BY (CUSTOMER_ID)
COMMENT 'Bronze: customers from SALESFORCE - one row per CUSTOMER_ID (latest version, soft deletes), LH columns + business columns'
TBLPROPERTIES ('retail_insights.layer' = 'bronze', 'retail_insights.source_object' = 'customers',
               'retail_insights.source_system' = 'SALESFORCE', 'retail_insights.business_key' = 'CUSTOMER_ID',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (9 rules, all ERROR).
-- Run once after the metadata tables exist, and again after changing a rule: this block is the full bronze rule set
-- of 'customers' (a rule removed here is deleted; is_active set by hand is kept; the stage rules are not touched).
-- Checked by notebooks/bronze/bronze_salesforce/customers.py (tests/validation/bronze_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'CUSTOMERS' AS OBJECT_NAME, 'RETAIL_INSIGHTS.BRONZE_SALESFORCE.CUSTOMERS' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('bronze.customers.not_null.CUSTOMER_ID', 'COLUMN', 'not_null', 'CUSTOMER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'business key CUSTOMER_ID is filled'),
    ('bronze.customers.unique.CUSTOMER_ID', 'COLUMN', 'unique', 'CUSTOMER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per CUSTOMER_ID'),
    ('bronze.customers.unique.LH_ROW_ID', 'COLUMN', 'unique', 'LH_ROW_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per LH_ROW_ID (record sequence)'),
    ('bronze.customers.accepted_values.LH_OPERATION_CHANGE', 'COLUMN', 'accepted_values', 'LH_OPERATION_CHANGE', array('INSERT', 'UPDATE', 'DELETE'), NULL, NULL, NULL, NULL, 'ERROR', 'LH_OPERATION_CHANGE is INSERT, UPDATE or DELETE'),
    ('bronze.customers.expression.flags_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(NOT LH_IS_DELETED OR (NOT LH_IS_ACTIVE AND LH_DELETED_DTS IS NOT NULL)) AND (LH_IS_DELETED OR LH_DELETED_DTS IS NULL) AND LH_IS_CURRENT', NULL, 'ERROR', 'flags agree: a deleted row is not active and has LH_DELETED_DTS; LH_IS_CURRENT is true'),
    ('bronze.customers.expression.key_hash', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'LH_KEY_HASH = md5(concat_ws(chr(124), CUSTOMER_ID))', NULL, 'ERROR', 'LH_KEY_HASH is the md5 of CUSTOMER_ID'),
    ('bronze.customers.stage_to_bronze', 'RECONCILIATION', 'stage_to_bronze', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'bronze rows = distinct business keys in the stage batches merged (LH_BATCH_ID <= the bronze watermark)'),
    ('bronze.customers.latest_version', 'RECONCILIATION', 'latest_version', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'every key holds the newest stage version (same LH_ROW_HASH as the latest stage row)'),
    ('bronze.customers.soft_deletes', 'RECONCILIATION', 'soft_deletes', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'LH_IS_DELETED = LH_DELETE_FLAG of the latest stage version for every key')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'CUSTOMERS' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.BRONZE_SALESFORCE.CUSTOMERS' THEN DELETE;
