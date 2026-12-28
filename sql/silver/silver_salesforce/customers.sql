-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Silver table DDL: retail_insights.silver_salesforce.customers
-- Loaded by: notebooks/silver/silver_salesforce/customers.py -> get_increment_silver(...) from retail_insights.bronze_salesforce.customers
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Grain    : one row per version of CUSTOMER_ID
-- History  : SCD2: a business change closes the current version and inserts a new one (history kept)
-- Load     : the bronze Change Data Feed: commits with _commit_version > object_state.watermark (layer SILVER),
--            one commit at a time, insert / update_postimage rows only, one row per key and commit (no duplicates);
--            the quarantine is retried first (metadata.silver_quarantine). Needs CDF on the bronze table (its DDL).
-- Layout   : 18 LH columns, then 17 typed business columns and 5 business columns added by silver
-- Change it: edit the spec in the notebook AND this file, then run the matching ALTER TABLE in the SQL Editor; the
--            load stops on a spec column that the table does not have.
-- Change Data Feed is on, so gold can read only the rows silver changed.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.silver_salesforce.customers (
  `LH_SK` BIGINT NOT NULL COMMENT 'Surrogate key: one per row (SCD2: per version), 1, 2, 3 ... - the key gold dimensions use',
  `LH_KEY_HASH` STRING NOT NULL COMMENT 'MD5 of the business key value(s) joined with | (the same value as in bronze)',
  `LH_ROW_HASH` STRING NOT NULL COMMENT 'MD5 of the business columns except SYSTEMMODIFIEDDATE / LASTMODIFIEDDATE (change detection)',
  `LH_VERSION` INT COMMENT 'Version of the key: 1 for the first load, + 1 for each business change',
  `LH_EFFECTIVE_FROM` TIMESTAMP COMMENT 'Start of the version: 1900-01-01 for version 1, else the change time in the source',
  `LH_EFFECTIVE_TO` TIMESTAMP COMMENT 'End of the version: 9999-12-31 while current (SCD2: the start of the next version)',
  `LH_IS_CURRENT` BOOLEAN COMMENT 'true = the current version of the key (SCD1: always true)',
  `LH_IS_DELETED` BOOLEAN COMMENT 'true = deleted in the source (soft delete: the row is kept)',
  `LH_IS_ACTIVE` BOOLEAN COMMENT 'true = not deleted and the business IS_ACTIVE (when the table has one) is not false',
  `LH_OPERATION_CHANGE` STRING COMMENT 'Change that created the version: INSERT | UPDATE | DELETE',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the silver run that last changed the row (metadata.batch_log)',
  `LH_BRONZE_BATCH_ID` INT COMMENT 'Bronze LH_BATCH_ID of the version loaded (lineage)',
  `LH_BRONZE_ROW_ID` BIGINT COMMENT 'Bronze LH_ROW_ID of the record (lineage)',
  `LH_BRONZE_COMMIT_VERSION` BIGINT COMMENT 'Bronze Delta commit version the row was read from (Change Data Feed _commit_version)',
  `LH_SOURCE_SYSTEM` STRING COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA',
  `LH_SRC_CHANGE_DTS` TIMESTAMP COMMENT 'When the record changed in the source (bronze LH_SRC_CHANGE_DTS)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the row was inserted into silver',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed in silver',
  `CUSTOMER_ID` STRING NOT NULL COMMENT 'From bronze CUSTOMER_ID, parsed as STRING, cleaning: upper(value)',
  `FIRST_NAME` STRING COMMENT 'From bronze FIRST_NAME, parsed as STRING, cleaning: initcap(value)',
  `LAST_NAME` STRING COMMENT 'From bronze LAST_NAME, parsed as STRING, cleaning: initcap(value)',
  `EMAIL` STRING COMMENT 'From bronze EMAIL, parsed as STRING, cleaning: lower(value)',
  `PHONE` STRING COMMENT 'From bronze PHONE, parsed as STRING, cleaning: nullif(regexp_replace(value, `[^0-9]`, ``), ``)',
  `GENDER` STRING COMMENT 'From bronze GENDER, parsed as STRING, cleaning: upper(value)',
  `DATE_OF_BIRTH` DATE COMMENT 'From bronze DATE_OF_BIRTH, parsed as DATE, cleaning: trimmed',
  `ADDRESS_LINE` STRING COMMENT 'From bronze ADDRESS_LINE, parsed as STRING, cleaning: trimmed',
  `CITY` STRING COMMENT 'From bronze CITY, parsed as STRING, cleaning: initcap(value)',
  `STATE` STRING COMMENT 'From bronze STATE, parsed as STRING, cleaning: upper(value)',
  `ZIP_CODE` STRING COMMENT 'From bronze ZIP_CODE, parsed as STRING, cleaning: lpad(regexp_replace(value, `[^0-9]`, ``), 5, `0`)',
  `SIGNUP_DATE` DATE COMMENT 'From bronze SIGNUP_DATE, parsed as DATE, cleaning: trimmed',
  `IS_ACTIVE` BOOLEAN COMMENT 'From bronze IS_ACTIVE, parsed as BOOLEAN, cleaning: trimmed',
  `CREATED_AT` TIMESTAMP COMMENT 'From bronze CREATED_AT, parsed as TIMESTAMP, cleaning: trimmed',
  `IS_DELETED` BOOLEAN COMMENT 'From bronze IS_DELETED, parsed as BOOLEAN, cleaning: trimmed',
  `SYSTEMMODIFIEDDATE` TIMESTAMP COMMENT 'From bronze SYSTEMMODIFIEDDATE, parsed as TIMESTAMP, cleaning: trimmed',
  `LASTMODIFIEDDATE` TIMESTAMP COMMENT 'From bronze LASTMODIFIEDDATE, parsed as TIMESTAMP, cleaning: trimmed',
  `FULL_NAME` STRING COMMENT 'Business column added by silver: concat_ws(` `, FIRST_NAME, LAST_NAME)',
  `EMAIL_MISSING` BOOLEAN COMMENT 'Business column added by silver: EMAIL IS NULL',
  `EMAIL_DOMAIN` STRING COMMENT 'Business column added by silver: substring_index(EMAIL, `@`, -1)',
  `BIRTH_YEAR` INT COMMENT 'Business column added by silver: year(DATE_OF_BIRTH)',
  `SIGNUP_YEAR_MONTH` STRING COMMENT 'Business column added by silver: date_format(SIGNUP_DATE, `yyyy-MM`)',
  CONSTRAINT pk_silver_customers PRIMARY KEY (LH_SK)
)
CLUSTER BY (LH_KEY_HASH)
COMMENT 'Silver: customers from SALESFORCE - typed and cleaned, business columns, SCD2, LH columns'
TBLPROPERTIES ('retail_insights.layer' = 'silver', 'retail_insights.source_object' = 'customers',
               'retail_insights.source_system' = 'SALESFORCE', 'retail_insights.business_key' = 'CUSTOMER_ID',
               'retail_insights.scd_type' = '2', 'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (10 rules).
-- Run once after the metadata tables exist, and again after changing a rule: this block is the full silver rule set
-- of 'customers' (a rule removed here is deleted; is_active set by hand is kept; other layers' rules are not touched).
-- Checked by notebooks/silver/silver_salesforce/customers.py (tests/validation/silver_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'CUSTOMERS' AS OBJECT_NAME, 'RETAIL_INSIGHTS.SILVER_SALESFORCE.CUSTOMERS' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('silver.customers.not_null.CUSTOMER_ID', 'COLUMN', 'not_null', 'CUSTOMER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'business key CUSTOMER_ID is filled'),
    ('silver.customers.unique_current.CUSTOMER_ID', 'COLUMN', 'unique_current', 'CUSTOMER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one current row per CUSTOMER_ID'),
    ('silver.customers.unique.LH_SK', 'COLUMN', 'unique', 'LH_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per LH_SK (surrogate key)'),
    ('silver.customers.unique.LH_KEY_HASH_LH_VERSION', 'COLUMN', 'unique', 'LH_KEY_HASH,LH_VERSION', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per key and version: a bronze commit read twice adds no duplicate row or version'),
    ('silver.customers.accepted_values.LH_OPERATION_CHANGE', 'COLUMN', 'accepted_values', 'LH_OPERATION_CHANGE', array('INSERT', 'UPDATE', 'DELETE'), NULL, NULL, NULL, NULL, 'ERROR', 'LH_OPERATION_CHANGE is INSERT, UPDATE or DELETE'),
    ('silver.customers.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(LH_IS_CURRENT AND year(LH_EFFECTIVE_TO) = 9999) OR (NOT LH_IS_CURRENT AND LH_EFFECTIVE_TO > LH_EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended (9999-12-31), closed versions end after they start'),
    ('silver.customers.expression.rule_1', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'LH_IS_DELETED OR NOT coalesce(DATE_OF_BIRTH > current_date(), false)', NULL, 'ERROR', 'DATE_OF_BIRTH must be in the past (rows that are not deleted)'),
    ('silver.customers.bronze_to_silver', 'RECONCILIATION', 'bronze_to_silver', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'every bronze key of the bronze version at the watermark is in silver or waits in the quarantine'),
    ('silver.customers.latest_version', 'RECONCILIATION', 'latest_version', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'every current silver row holds the latest bronze version of its key'),
    ('silver.customers.quarantine', 'RECONCILIATION', 'quarantine', NULL, NULL, NULL, NULL, NULL, NULL, 'WARN', 'rows waiting in metadata.silver_quarantine (retried every run)')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'CUSTOMERS' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.SILVER_SALESFORCE.CUSTOMERS' THEN DELETE;
