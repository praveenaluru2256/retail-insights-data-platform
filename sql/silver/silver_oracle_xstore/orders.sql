-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Silver table DDL: retail_insights.silver_oracle_xstore.orders
-- Loaded by: notebooks/silver/silver_oracle_xstore/orders.py -> get_increment_silver(...) from retail_insights.bronze_oracle_xstore.orders
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Grain    : one row per ORDER_ID
-- History  : SCD1: a business change updates the row in place (latest value only)
-- Load     : the bronze Change Data Feed: commits with _commit_version > object_state.watermark (layer SILVER),
--            one commit at a time, insert / update_postimage rows only, one row per key and commit (no duplicates);
--            the quarantine is retried first (metadata.silver_quarantine). Needs CDF on the bronze table (its DDL).
-- Layout   : 18 LH columns, then 16 typed business columns and 5 business columns added by silver
-- Change it: edit the spec in the notebook AND this file, then run the matching ALTER TABLE in the SQL Editor; the
--            load stops on a spec column that the table does not have.
-- Change Data Feed is on, so gold can read only the rows silver changed.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.silver_oracle_xstore.orders (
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
  `ORDER_ID` STRING NOT NULL COMMENT 'From bronze ORDER_ID, parsed as STRING, cleaning: upper(value)',
  `CUSTOMER_ID` STRING COMMENT 'From bronze CUSTOMER_ID, parsed as STRING, cleaning: upper(value)',
  `STORE_ID` STRING COMMENT 'From bronze STORE_ID, parsed as STRING, cleaning: upper(value)',
  `ORDER_TS` TIMESTAMP COMMENT 'From bronze ORDER_TS, parsed as TIMESTAMP, cleaning: trimmed',
  `CHANNEL` STRING COMMENT 'From bronze CHANNEL, parsed as STRING, cleaning: upper(value)',
  `ORDER_STATUS` STRING COMMENT 'From bronze ORDER_STATUS, parsed as STRING, cleaning: upper(value)',
  `PROMOTION_ID` STRING COMMENT 'From bronze PROMOTION_ID, parsed as STRING, cleaning: upper(value)',
  `SUBTOTAL_AMOUNT` DECIMAL(18,2) COMMENT 'From bronze SUBTOTAL_AMOUNT, parsed as DECIMAL(18,2), cleaning: trimmed',
  `DISCOUNT_AMOUNT` DECIMAL(18,2) COMMENT 'From bronze DISCOUNT_AMOUNT, parsed as DECIMAL(18,2), cleaning: coalesce(value, 0)',
  `TAX_AMOUNT` DECIMAL(18,2) COMMENT 'From bronze TAX_AMOUNT, parsed as DECIMAL(18,2), cleaning: coalesce(value, 0)',
  `TOTAL_AMOUNT` DECIMAL(18,2) COMMENT 'From bronze TOTAL_AMOUNT, parsed as DECIMAL(18,2), cleaning: trimmed',
  `CURRENCY` STRING COMMENT 'From bronze CURRENCY, parsed as STRING, cleaning: upper(value)',
  `CREATED_AT` TIMESTAMP COMMENT 'From bronze CREATED_AT, parsed as TIMESTAMP, cleaning: trimmed',
  `IS_DELETED` BOOLEAN COMMENT 'From bronze IS_DELETED, parsed as BOOLEAN, cleaning: trimmed',
  `SYSTEMMODIFIEDDATE` TIMESTAMP COMMENT 'From bronze SYSTEMMODIFIEDDATE, parsed as TIMESTAMP, cleaning: trimmed',
  `LASTMODIFIEDDATE` TIMESTAMP COMMENT 'From bronze LASTMODIFIEDDATE, parsed as TIMESTAMP, cleaning: trimmed',
  `ORDER_DATE` DATE COMMENT 'Business column added by silver: to_date(ORDER_TS)',
  `ORDER_HOUR` INT COMMENT 'Business column added by silver: hour(ORDER_TS)',
  `NET_AMOUNT` DECIMAL(18,2) COMMENT 'Business column added by silver: SUBTOTAL_AMOUNT - DISCOUNT_AMOUNT',
  `IS_PROMO_ORDER` BOOLEAN COMMENT 'Business column added by silver: PROMOTION_ID IS NOT NULL',
  `IS_CANCELLED` BOOLEAN COMMENT 'Business column added by silver: ORDER_STATUS = `CANCELLED`',
  CONSTRAINT pk_silver_orders PRIMARY KEY (LH_SK)
)
CLUSTER BY (LH_KEY_HASH)
COMMENT 'Silver: orders from ORACLE_XSTORE - typed and cleaned, business columns, SCD1, LH columns'
TBLPROPERTIES ('retail_insights.layer' = 'silver', 'retail_insights.source_object' = 'orders',
               'retail_insights.source_system' = 'ORACLE_XSTORE', 'retail_insights.business_key' = 'ORDER_ID',
               'retail_insights.scd_type' = '1', 'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (13 rules).
-- Run once after the metadata tables exist, and again after changing a rule: this block is the full silver rule set
-- of 'orders' (a rule removed here is deleted; is_active set by hand is kept; other layers' rules are not touched).
-- Checked by notebooks/silver/silver_oracle_xstore/orders.py (tests/validation/silver_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'ORDERS' AS OBJECT_NAME, 'RETAIL_INSIGHTS.SILVER_ORACLE_XSTORE.ORDERS' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('silver.orders.not_null.ORDER_ID', 'COLUMN', 'not_null', 'ORDER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'business key ORDER_ID is filled'),
    ('silver.orders.unique_current.ORDER_ID', 'COLUMN', 'unique_current', 'ORDER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one current row per ORDER_ID'),
    ('silver.orders.unique.LH_SK', 'COLUMN', 'unique', 'LH_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per LH_SK (surrogate key)'),
    ('silver.orders.unique.LH_KEY_HASH_LH_VERSION', 'COLUMN', 'unique', 'LH_KEY_HASH,LH_VERSION', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per key and version: a bronze commit read twice adds no duplicate row or version'),
    ('silver.orders.accepted_values.LH_OPERATION_CHANGE', 'COLUMN', 'accepted_values', 'LH_OPERATION_CHANGE', array('INSERT', 'UPDATE', 'DELETE'), NULL, NULL, NULL, NULL, 'ERROR', 'LH_OPERATION_CHANGE is INSERT, UPDATE or DELETE'),
    ('silver.orders.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(LH_IS_CURRENT AND year(LH_EFFECTIVE_TO) = 9999) OR (NOT LH_IS_CURRENT AND LH_EFFECTIVE_TO > LH_EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended (9999-12-31), closed versions end after they start'),
    ('silver.orders.expression.rule_1', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'LH_IS_DELETED OR NOT coalesce(CUSTOMER_ID IS NULL, false)', NULL, 'ERROR', 'CUSTOMER_ID is required (rows that are not deleted)'),
    ('silver.orders.expression.rule_2', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'LH_IS_DELETED OR NOT coalesce(STORE_ID IS NULL, false)', NULL, 'ERROR', 'STORE_ID is required (rows that are not deleted)'),
    ('silver.orders.expression.rule_3', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'LH_IS_DELETED OR NOT coalesce(ORDER_TS IS NULL, false)', NULL, 'ERROR', 'ORDER_TS is required (rows that are not deleted)'),
    ('silver.orders.expression.rule_4', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'LH_IS_DELETED OR NOT coalesce(TOTAL_AMOUNT < 0, false)', NULL, 'ERROR', 'TOTAL_AMOUNT must be >= 0 (rows that are not deleted)'),
    ('silver.orders.bronze_to_silver', 'RECONCILIATION', 'bronze_to_silver', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'every bronze key of the bronze version at the watermark is in silver or waits in the quarantine'),
    ('silver.orders.latest_version', 'RECONCILIATION', 'latest_version', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'every current silver row holds the latest bronze version of its key'),
    ('silver.orders.quarantine', 'RECONCILIATION', 'quarantine', NULL, NULL, NULL, NULL, NULL, NULL, 'WARN', 'rows waiting in metadata.silver_quarantine (retried every run)')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'ORDERS' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.SILVER_ORACLE_XSTORE.ORDERS' THEN DELETE;
