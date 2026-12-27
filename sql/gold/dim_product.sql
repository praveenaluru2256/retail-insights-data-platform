-- =============================================================
-- Gold table DDL: retail_insights.gold.dim_product  (dimension: product (SCD2: a new version per price / category change))
-- Loaded by: notebooks/gold/dim_product.py -> get_increment_gold(...) from retail_insights.silver_sap_s4hana.products
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : PRODUCT_SK (one row per silver version: SCD2)
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.dim_product (
  `PRODUCT_SK` BIGINT NOT NULL COMMENT 'Surrogate key (= silver LH_SK; one per version); -1 = unknown',
  `PRODUCT_ID` STRING COMMENT 'From silver products.PRODUCT_ID',
  `SKU` STRING COMMENT 'From silver products.SKU',
  `PRODUCT_NAME` STRING COMMENT 'From silver products.PRODUCT_NAME',
  `CATEGORY` STRING COMMENT 'From silver products.CATEGORY',
  `SUBCATEGORY` STRING COMMENT 'From silver products.SUBCATEGORY',
  `BRAND` STRING COMMENT 'From silver products.BRAND',
  `SUPPLIER_ID` STRING COMMENT 'From silver products.SUPPLIER_ID',
  `UNIT_COST` DECIMAL(18,2) COMMENT 'From silver products.UNIT_COST',
  `LIST_PRICE` DECIMAL(18,2) COMMENT 'From silver products.LIST_PRICE',
  `IS_ACTIVE` BOOLEAN COMMENT 'From silver products.IS_ACTIVE',
  `LAUNCH_DATE` DATE COMMENT 'From silver products.LAUNCH_DATE',
  `MARGIN_AMOUNT` DECIMAL(18,2) COMMENT 'From silver products.MARGIN_AMOUNT',
  `MARGIN_PCT` DECIMAL(7,2) COMMENT 'From silver products.MARGIN_PCT',
  `PRICE_BAND` STRING COMMENT 'From silver products.PRICE_BAND',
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
  CONSTRAINT pk_gold_dim_product PRIMARY KEY (PRODUCT_SK)
)
CLUSTER BY (PRODUCT_SK)
COMMENT 'Gold dimension: product (SCD2: a new version per price / category change)'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'dimension',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (4 rules).
-- Checked by notebooks/gold/dim_product.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'dim_product' AS object_name, 'retail_insights.gold.dim_product' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_product.not_null.PRODUCT_SK', 'COLUMN', 'not_null', 'PRODUCT_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'PRODUCT_SK is filled'),
    ('gold.dim_product.unique.PRODUCT_SK', 'COLUMN', 'unique', 'PRODUCT_SK', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per PRODUCT_SK'),
    ('gold.dim_product.expression.scd_consistent', 'ROW', 'expression', NULL, NULL, NULL, NULL, '(IS_CURRENT AND year(EFFECTIVE_TO) = 9999) OR (NOT IS_CURRENT AND EFFECTIVE_TO > EFFECTIVE_FROM)', NULL, 'ERROR', 'current versions are open-ended, closed versions end after they start'),
    ('gold.dim_product.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) + 1 FROM retail_insights.silver_sap_s4hana.products', NULL, 'ERROR', 'one row per silver products row (every version) + 1 special member(s)')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'dim_product' AND t.target_table = 'retail_insights.gold.dim_product' THEN DELETE;
