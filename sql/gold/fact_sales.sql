-- =============================================================
-- Gold table DDL: retail_insights.gold.fact_sales  (fact: one row per order line (sales, discount, cost, margin))
-- Loaded by: notebooks/gold/fact_sales.py -> get_increment_gold(...) from retail_insights.silver_oracle_xstore.order_items
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : ORDER_ITEM_ID
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.fact_sales (
  `ORDER_ITEM_ID` STRING NOT NULL COMMENT 'Order line (grain)',
  `ORDER_ID` STRING COMMENT 'Order',
  `LINE_NUMBER` INT COMMENT 'Line number in the order',
  `DATE_KEY` INT COMMENT 'Order date -> dim_date',
  `CUSTOMER_SK` BIGINT COMMENT 'Customer version at order time -> dim_customer',
  `PRODUCT_SK` BIGINT COMMENT 'Product version at order time -> dim_product',
  `STORE_SK` BIGINT COMMENT 'Store version at order time -> dim_store',
  `PROMOTION_SK` BIGINT COMMENT 'Promotion -> dim_promotion (0 = none)',
  `ORDER_TS` TIMESTAMP COMMENT 'When the order was placed',
  `CHANNEL` STRING COMMENT 'STORE | ONLINE | MOBILE',
  `ORDER_STATUS` STRING COMMENT 'Order status',
  `IS_CANCELLED` BOOLEAN COMMENT 'Order cancelled',
  `QUANTITY` INT COMMENT 'Units',
  `UNIT_PRICE` DECIMAL(18,2) COMMENT 'Price per unit',
  `GROSS_AMOUNT` DECIMAL(18,2) COMMENT 'QUANTITY x UNIT_PRICE',
  `DISCOUNT_AMOUNT` DECIMAL(18,2) COMMENT 'Line discount',
  `NET_AMOUNT` DECIMAL(18,2) COMMENT 'Line total after discount (net sales)',
  `UNIT_COST` DECIMAL(18,2) COMMENT 'Product cost per unit at order time',
  `COST_AMOUNT` DECIMAL(18,2) COMMENT 'QUANTITY x UNIT_COST',
  `MARGIN_AMOUNT` DECIMAL(18,2) COMMENT 'NET_AMOUNT - COST_AMOUNT',
  `IS_DELETED` BOOLEAN COMMENT 'Line or order deleted in the source',
  `LH_SOURCE_BATCH_ID` INT COMMENT 'Highest silver LH_BATCH_ID the row was built from (lineage)',
  `LH_ROW_HASH` STRING NOT NULL COMMENT 'MD5 of the gold business columns (change detection)',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the gold run that last changed the row (metadata.batch_log)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the row was inserted into gold',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed in gold',
  CONSTRAINT pk_gold_fact_sales PRIMARY KEY (ORDER_ITEM_ID)
)
CLUSTER BY (ORDER_ITEM_ID)
COMMENT 'Gold fact: one row per order line (sales, discount, cost, margin)'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'fact',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (6 rules).
-- Checked by notebooks/gold/fact_sales.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'fact_sales' AS object_name, 'retail_insights.gold.fact_sales' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.fact_sales.not_null.ORDER_ITEM_ID', 'COLUMN', 'not_null', 'ORDER_ITEM_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'grain key is filled'),
    ('gold.fact_sales.unique.ORDER_ITEM_ID', 'COLUMN', 'unique', 'ORDER_ITEM_ID', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per grain key'),
    ('gold.fact_sales.expression.keys_filled', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'CUSTOMER_SK IS NOT NULL AND PRODUCT_SK IS NOT NULL AND STORE_SK IS NOT NULL AND PROMOTION_SK IS NOT NULL AND DATE_KEY IS NOT NULL', NULL, 'ERROR', 'every dimension key is filled (-1 when unknown)'),
    ('gold.fact_sales.expression.amounts', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'IS_DELETED OR (QUANTITY > 0 AND NET_AMOUNT >= 0)', NULL, 'ERROR', 'lines that are not deleted have QUANTITY > 0 and NET_AMOUNT >= 0'),
    ('gold.fact_sales.expression.no_unknown_members', 'ROW', 'expression', NULL, NULL, NULL, NULL, 'CUSTOMER_SK <> -1 AND PRODUCT_SK <> -1 AND STORE_SK <> -1 AND PROMOTION_SK <> -1 AND DATE_KEY <> -1', NULL, 'WARN', 'no row points to an unknown member (-1); such rows are re-resolved by every run'),
    ('gold.fact_sales.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT count(*) FROM retail_insights.silver_oracle_xstore.order_items oi JOIN retail_insights.silver_oracle_xstore.orders o ON o.ORDER_ID = oi.ORDER_ID AND o.LH_IS_CURRENT WHERE oi.LH_IS_CURRENT', NULL, 'ERROR', 'one row per current silver row of the grain')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'fact_sales' AND t.target_table = 'retail_insights.gold.fact_sales' THEN DELETE;
