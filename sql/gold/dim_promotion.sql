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
  SELECT rule_id, 'dim_promotion' AS object_name, 'retail_insights.gold.dim_promotion' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_promotion.not_null.PROMOTION_SK', 'COLUMN', 'not_null', 'PROMOTION_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'PROMOTION_SK is filled'),
    ('gold.dim_promotion.unique.PROMOTION_SK', 'COLUMN', 'unique', 'PROMOTION_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per PROMOTION_SK'),
    ('gold.dim_promotion.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(IS_CURRENT AND year(EFFECTIVE_TO) = 9999) OR (NOT IS_CURRENT AND EFFECTIVE_TO > EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended, closed versions end after they start'),
    ('gold.dim_promotion.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) + 2 FROM retail_insights.silver_salesforce_mc.promotions', NULL, 'ERROR', 'one row per silver promotions row (every version) + 2 special member(s)')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'dim_promotion' AND t.target_table = 'retail_insights.gold.dim_promotion' THEN DELETE;
