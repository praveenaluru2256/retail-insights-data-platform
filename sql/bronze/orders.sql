-- =============================================================
-- Bronze table DDL: retail_insights.bronze.orders
-- Loaded by: notebooks/bronze/orders.py -> get_increment_bronze(...) from retail_insights.stage_oracle_xstore.orders
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Grain    : one row per business key (ORDER_ID) - the latest version; deletes are soft (LH_IS_DELETED)
-- Load     : MERGE per stage batch (stage LH_BATCH_ID > object_state.watermark, layer BRONZE), oldest first
-- Layout   : 17 LH columns first, then 16 business columns (STRING, as in stage)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (a new stage column:
--            ALTER TABLE retail_insights.bronze.orders ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- Change Data Feed is on, so silver can read only the rows bronze changed.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.bronze.orders (
  `LH_BUSINESS_KEY` STRING NOT NULL COMMENT 'Business key value(s), joined with | (e.g. S001|P0042 for inventory)',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the bronze run that last changed the row (metadata.batch_log)',
  `LH_STAGE_BATCH_ID` INT COMMENT 'Stage LH_BATCH_ID of the version held (the bronze watermark counts these)',
  `LH_STAGE_ROW_ID` BIGINT COMMENT 'Stage LH_ROW_ID of the version held (lineage back to the stage row)',
  `LH_SOURCE_SYSTEM` STRING COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA',
  `LH_SOURCE_FILE_NAME` STRING COMMENT 'Source feed (object), e.g. customers',
  `LH_SOURCE_FILE_PATH` STRING COMMENT 'Archive path of the delivery the version came from (stage LH_SOURCE_FILE_PATH)',
  `LH_SRC_CHANGE_DTS` TIMESTAMP COMMENT 'When the record changed in the source (stage LH_SRC_CHANGE_DTS)',
  `LH_DELTA_MS` BIGINT COMMENT 'Version: the delta column (object_config.delta_column) in epoch milliseconds',
  `LH_HASH_DIFF` STRING COMMENT 'SHA-256 of all business columns: changes when any business value changes',
  `LH_OPERATION_CHANGE` STRING COMMENT 'Last change applied by the MERGE: INSERT | UPDATE | DELETE',
  `LH_IS_DELETED` BOOLEAN COMMENT 'true = deleted in the source (soft delete: the row is kept)',
  `LH_IS_ACTIVE` BOOLEAN COMMENT 'true = not deleted and the business IS_ACTIVE (when the table has one) is not false',
  `LH_IS_CURRENT` BOOLEAN COMMENT 'true = the row holds the current version of the key (always true in bronze: one row per key; silver SCD2 keeps history rows with false)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the key was first inserted into bronze',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed by a MERGE',
  `LH_DELETED_DTS` TIMESTAMP COMMENT 'When the source delete was applied (NULL while the key exists)',
  `ORDER_ID` STRING NOT NULL COMMENT 'Business column (as delivered)',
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
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)',
  CONSTRAINT pk_bronze_orders PRIMARY KEY (ORDER_ID)
)
CLUSTER BY (ORDER_ID)
COMMENT 'Bronze: orders from ORACLE_XSTORE - one row per ORDER_ID (latest version, soft deletes), LH columns + business columns'
TBLPROPERTIES ('retail_insights.layer' = 'bronze', 'retail_insights.source_object' = 'orders',
               'retail_insights.source_system' = 'ORACLE_XSTORE', 'retail_insights.business_key' = 'ORDER_ID',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (7 rules, all ERROR).
-- Run once after the metadata tables exist, and again after changing a rule: this block is the full bronze rule set
-- of 'orders' (a rule removed here is deleted; is_active set by hand is kept; the stage rules are not touched).
-- Checked by notebooks/bronze/orders.py (tests/validation/bronze_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'orders' AS object_name, 'retail_insights.bronze.orders' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('bronze.orders.not_null.ORDER_ID', 'COLUMN', 'not_null', 'ORDER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'business key ORDER_ID is filled'),
    ('bronze.orders.unique.ORDER_ID', 'COLUMN', 'unique', 'ORDER_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per ORDER_ID'),
    ('bronze.orders.accepted_values.LH_OPERATION_CHANGE', 'COLUMN', 'accepted_values', 'LH_OPERATION_CHANGE', array('INSERT', 'UPDATE', 'DELETE'), NULL, NULL, NULL, NULL, 'ERROR', 'LH_OPERATION_CHANGE is INSERT, UPDATE or DELETE'),
    ('bronze.orders.expression.flags_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(NOT LH_IS_DELETED OR (NOT LH_IS_ACTIVE AND LH_DELETED_DTS IS NOT NULL)) AND (LH_IS_DELETED OR LH_DELETED_DTS IS NULL) AND LH_IS_CURRENT', NULL, 'ERROR', 'flags agree: a deleted row is not active and has LH_DELETED_DTS; LH_IS_CURRENT is true'),
    ('bronze.orders.stage_to_bronze', 'RECONCILIATION', 'stage_to_bronze', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'bronze rows = distinct business keys in the stage batches merged (LH_BATCH_ID <= the bronze watermark)'),
    ('bronze.orders.latest_version', 'RECONCILIATION', 'latest_version', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'every key holds the newest stage version (same LH_HASH_DIFF as the latest stage row)'),
    ('bronze.orders.soft_deletes', 'RECONCILIATION', 'soft_deletes', NULL, NULL, NULL, NULL, NULL, NULL, 'ERROR', 'LH_IS_DELETED = the latest stage version''s LH_DELETE_FLAG for every key')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'orders' AND t.target_table = 'retail_insights.bronze.orders' THEN DELETE;
