-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold table DDL: retail_insights.gold.dim_promotion  (dimension: promotion (SCD1: latest values; 0 = no promotion))
-- Loaded by: notebooks/gold/dim_promotion.py -> get_increment_gold(...) from retail_insights.silver_salesforce_mc.promotions
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : PROMOTION_SK (one row per silver version: SCD1)
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.dim_promotion (
  `PROMOTION_SK` BIGINT NOT NULL COMMENT 'Surrogate key (= silver LH_SK; one per promotion); -1 = unknown',
  `PROMOTION_ID` STRING COMMENT 'From silver promotions.PROMOTION_ID',
  `PROMOTION_NAME` STRING COMMENT 'From silver promotions.PROMOTION_NAME',
  `PROMOTION_TYPE` STRING COMMENT 'From silver promotions.PROMOTION_TYPE',
  `DISCOUNT_PCT` DECIMAL(5,2) COMMENT 'From silver promotions.DISCOUNT_PCT',
  `APPLIES_TO_CATEGORY` STRING COMMENT 'From silver promotions.APPLIES_TO_CATEGORY',
  `START_DATE` DATE COMMENT 'From silver promotions.START_DATE',
  `END_DATE` DATE COMMENT 'From silver promotions.END_DATE',
  `IS_ACTIVE` BOOLEAN COMMENT 'From silver promotions.IS_ACTIVE',
  `DURATION_DAYS` INT COMMENT 'From silver promotions.DURATION_DAYS',
  `START_YEAR_MONTH` STRING COMMENT 'From silver promotions.START_YEAR_MONTH',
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
  CONSTRAINT pk_gold_dim_promotion PRIMARY KEY (PROMOTION_SK)
)
CLUSTER BY (PROMOTION_SK)
COMMENT 'Gold dimension: promotion (SCD1: latest values; 0 = no promotion)'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'dimension',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (4 rules).
-- Checked by notebooks/gold/dim_promotion.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'DIM_PROMOTION' AS OBJECT_NAME, 'RETAIL_INSIGHTS.GOLD.DIM_PROMOTION' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_promotion.not_null.PROMOTION_SK', 'COLUMN', 'not_null', 'PROMOTION_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'PROMOTION_SK is filled'),
    ('gold.dim_promotion.unique.PROMOTION_SK', 'COLUMN', 'unique', 'PROMOTION_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per PROMOTION_SK'),
    ('gold.dim_promotion.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(IS_CURRENT AND year(EFFECTIVE_TO) = 9999) OR (NOT IS_CURRENT AND EFFECTIVE_TO > EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended, closed versions end after they start'),
    ('gold.dim_promotion.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) + 2 FROM retail_insights.silver_salesforce_mc.promotions', NULL, 'ERROR', 'one row per silver promotions row (every version) + 2 special member(s)')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'DIM_PROMOTION' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.GOLD.DIM_PROMOTION' THEN DELETE;
