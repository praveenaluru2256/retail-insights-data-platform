-- =============================================================
-- Gold table DDL: retail_insights.gold.dim_store  (dimension: store (SCD2: a new version per manager / region change))
-- Loaded by: notebooks/gold/dim_store.py -> get_increment_gold(...) from retail_insights.silver_workday.stores
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : STORE_SK (one row per silver version: SCD2)
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.dim_store (
  `STORE_SK` BIGINT NOT NULL COMMENT 'Surrogate key (= silver LH_SK; one per version); -1 = unknown',
  `STORE_ID` STRING COMMENT 'From silver stores.STORE_ID',
  `STORE_NAME` STRING COMMENT 'From silver stores.STORE_NAME',
  `STORE_TYPE` STRING COMMENT 'From silver stores.STORE_TYPE',
  `CITY` STRING COMMENT 'From silver stores.CITY',
  `STATE` STRING COMMENT 'From silver stores.STATE',
  `ZIP_CODE` STRING COMMENT 'From silver stores.ZIP_CODE',
  `REGION` STRING COMMENT 'From silver stores.REGION',
  `MANAGER_NAME` STRING COMMENT 'From silver stores.MANAGER_NAME',
  `OPENED_DATE` DATE COMMENT 'From silver stores.OPENED_DATE',
  `SQUARE_FEET` INT COMMENT 'From silver stores.SQUARE_FEET',
  `IS_ACTIVE` BOOLEAN COMMENT 'From silver stores.IS_ACTIVE',
  `IS_ONLINE` BOOLEAN COMMENT 'From silver stores.IS_ONLINE',
  `STORE_SIZE_BAND` STRING COMMENT 'From silver stores.STORE_SIZE_BAND',
  `OPENED_YEAR` INT COMMENT 'From silver stores.OPENED_YEAR',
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
  CONSTRAINT pk_gold_dim_store PRIMARY KEY (STORE_SK)
)
CLUSTER BY (STORE_SK)
COMMENT 'Gold dimension: store (SCD2: a new version per manager / region change)'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'dimension',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (4 rules).
-- Checked by notebooks/gold/dim_store.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'dim_store' AS object_name, 'retail_insights.gold.dim_store' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_store.not_null.STORE_SK', 'COLUMN', 'not_null', 'STORE_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'STORE_SK is filled'),
    ('gold.dim_store.unique.STORE_SK', 'COLUMN', 'unique', 'STORE_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per STORE_SK'),
    ('gold.dim_store.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(IS_CURRENT AND year(EFFECTIVE_TO) = 9999) OR (NOT IS_CURRENT AND EFFECTIVE_TO > EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended, closed versions end after they start'),
    ('gold.dim_store.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) + 1 FROM retail_insights.silver_workday.stores', NULL, 'ERROR', 'one row per silver stores row (every version) + 1 special member(s)')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'dim_store' AND t.target_table = 'retail_insights.gold.dim_store' THEN DELETE;
