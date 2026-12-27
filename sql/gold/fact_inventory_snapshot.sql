-- =============================================================
-- Gold table DDL: retail_insights.gold.fact_inventory_snapshot  (fact: current stock per store and product)
-- Loaded by: notebooks/gold/fact_inventory_snapshot.py -> get_increment_gold(...) from retail_insights.silver_manhattan_wms.inventory
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : STORE_ID, PRODUCT_ID
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.fact_inventory_snapshot (
  `STORE_ID` STRING NOT NULL COMMENT 'Store (grain, with PRODUCT_ID)',
  `PRODUCT_ID` STRING NOT NULL COMMENT 'Product (grain)',
  `DATE_KEY` INT COMMENT 'Snapshot date -> dim_date',
  `STORE_SK` BIGINT COMMENT 'Current store version',
  `PRODUCT_SK` BIGINT COMMENT 'Current product version',
  `QUANTITY_ON_HAND` INT COMMENT 'Units in stock',
  `REORDER_POINT` INT COMMENT 'Reorder when at or below',
  `REORDER_QUANTITY` INT COMMENT 'Units to reorder',
  `STOCK_STATUS` STRING COMMENT 'OUT_OF_STOCK | LOW_STOCK | IN_STOCK',
  `REORDER_NEEDED` BOOLEAN COMMENT 'At or below the reorder point',
  `LAST_RESTOCK_DATE` DATE COMMENT 'Last restock',
  `UNIT_COST` DECIMAL(18,2) COMMENT 'Current product cost',
  `INVENTORY_VALUE` DECIMAL(18,2) COMMENT 'QUANTITY_ON_HAND x UNIT_COST',
  `IS_DELETED` BOOLEAN COMMENT 'Deleted in the source',
  `LH_SOURCE_BATCH_ID` INT COMMENT 'Highest silver LH_BATCH_ID the row was built from (lineage)',
  `LH_ROW_HASH` STRING NOT NULL COMMENT 'MD5 of the gold business columns (change detection)',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the gold run that last changed the row (metadata.batch_log)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the row was inserted into gold',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed in gold',
  CONSTRAINT pk_gold_fact_inventory_snapshot PRIMARY KEY (STORE_ID, PRODUCT_ID)
)
CLUSTER BY (STORE_ID, PRODUCT_ID)
COMMENT 'Gold fact: current stock per store and product'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'fact',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (6 rules).
-- Checked by notebooks/gold/fact_inventory_snapshot.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'fact_inventory_snapshot' AS object_name, 'retail_insights.gold.fact_inventory_snapshot' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.fact_inventory_snapshot.not_null.STORE_ID_PRODUCT_ID', 'COLUMN', 'not_null', 'STORE_ID,PRODUCT_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'grain key is filled'),
    ('gold.fact_inventory_snapshot.unique.STORE_ID_PRODUCT_ID', 'COLUMN', 'unique', 'STORE_ID,PRODUCT_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per grain key'),
    ('gold.fact_inventory_snapshot.expression.keys_filled', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'STORE_SK IS NOT NULL AND PRODUCT_SK IS NOT NULL AND DATE_KEY IS NOT NULL', NULL, 'ERROR', 'every dimension key is filled (-1 when unknown)'),
    ('gold.fact_inventory_snapshot.expression.amounts', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'IS_DELETED OR QUANTITY_ON_HAND >= 0', NULL, 'ERROR', 'stock that is not deleted is >= 0'),
    ('gold.fact_inventory_snapshot.expression.no_unknown_members', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'STORE_SK <> -1 AND PRODUCT_SK <> -1 AND DATE_KEY <> -1', NULL, 'WARN', 'no row points to an unknown member (-1); such rows are re-resolved by every run'),
    ('gold.fact_inventory_snapshot.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) FROM retail_insights.silver_manhattan_wms.inventory WHERE LH_IS_CURRENT', NULL, 'ERROR', 'one row per current silver row of the grain')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'fact_inventory_snapshot' AND t.target_table = 'retail_insights.gold.fact_inventory_snapshot' THEN DELETE;
