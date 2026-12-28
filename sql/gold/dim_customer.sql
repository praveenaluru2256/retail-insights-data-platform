-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold table DDL: retail_insights.gold.dim_customer  (dimension: customer (SCD2: a new version per address / profile change))
-- Loaded by: notebooks/gold/dim_customer.py -> get_increment_gold(...) from retail_insights.silver_salesforce.customers
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : CUSTOMER_SK (one row per silver version: SCD2)
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.dim_customer (
  `CUSTOMER_SK` BIGINT NOT NULL COMMENT 'Surrogate key (= silver LH_SK; one per version); -1 = unknown',
  `CUSTOMER_ID` STRING COMMENT 'From silver customers.CUSTOMER_ID',
  `FIRST_NAME` STRING COMMENT 'From silver customers.FIRST_NAME',
  `LAST_NAME` STRING COMMENT 'From silver customers.LAST_NAME',
  `EMAIL` STRING COMMENT 'From silver customers.EMAIL',
  `PHONE` STRING COMMENT 'From silver customers.PHONE',
  `GENDER` STRING COMMENT 'From silver customers.GENDER',
  `DATE_OF_BIRTH` DATE COMMENT 'From silver customers.DATE_OF_BIRTH',
  `ADDRESS_LINE` STRING COMMENT 'From silver customers.ADDRESS_LINE',
  `CITY` STRING COMMENT 'From silver customers.CITY',
  `STATE` STRING COMMENT 'From silver customers.STATE',
  `ZIP_CODE` STRING COMMENT 'From silver customers.ZIP_CODE',
  `SIGNUP_DATE` DATE COMMENT 'From silver customers.SIGNUP_DATE',
  `IS_ACTIVE` BOOLEAN COMMENT 'From silver customers.IS_ACTIVE',
  `FULL_NAME` STRING COMMENT 'From silver customers.FULL_NAME',
  `EMAIL_MISSING` BOOLEAN COMMENT 'From silver customers.EMAIL_MISSING',
  `EMAIL_DOMAIN` STRING COMMENT 'From silver customers.EMAIL_DOMAIN',
  `BIRTH_YEAR` INT COMMENT 'From silver customers.BIRTH_YEAR',
  `SIGNUP_YEAR_MONTH` STRING COMMENT 'From silver customers.SIGNUP_YEAR_MONTH',
  `IS_DELETED` BOOLEAN COMMENT 'Deleted in the source',
  `VERSION` INT COMMENT 'Version of the record (silver LH_VERSION)',
  `EFFECTIVE_FROM` TIMESTAMP COMMENT 'Version valid from (1900-01-01 for the first version)',
  `EFFECTIVE_TO` TIMESTAMP COMMENT 'Version valid until (9999-12-31 while current)',
  `IS_CURRENT` BOOLEAN COMMENT 'true = current version',
  `LH_SOURCE_BATCH_ID` INT COMMENT 'Highest silver LH_BATCH_ID the row was built from (lineage)',
  `LH_ROW_HASH` STRING NOT NULL COMMENT 'MD5 of the gold business columns (change detection)',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the gold run that last changed the row (metadata.batch_log)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the row was inserted into gold',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed in gold',
  CONSTRAINT pk_gold_dim_customer PRIMARY KEY (CUSTOMER_SK)
)
CLUSTER BY (CUSTOMER_SK)
COMMENT 'Gold dimension: customer (SCD2: a new version per address / profile change)'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'dimension',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (4 rules).
-- Checked by notebooks/gold/dim_customer.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'DIM_CUSTOMER' AS OBJECT_NAME, 'RETAIL_INSIGHTS.GOLD.DIM_CUSTOMER' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_customer.not_null.CUSTOMER_SK', 'COLUMN', 'not_null', 'CUSTOMER_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'CUSTOMER_SK is filled'),
    ('gold.dim_customer.unique.CUSTOMER_SK', 'COLUMN', 'unique', 'CUSTOMER_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per CUSTOMER_SK'),
    ('gold.dim_customer.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(IS_CURRENT AND year(EFFECTIVE_TO) = 9999) OR (NOT IS_CURRENT AND EFFECTIVE_TO > EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended, closed versions end after they start'),
    ('gold.dim_customer.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) + 1 FROM retail_insights.silver_salesforce.customers', NULL, 'ERROR', 'one row per silver customers row (every version) + 1 special member(s)')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'DIM_CUSTOMER' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.GOLD.DIM_CUSTOMER' THEN DELETE;
