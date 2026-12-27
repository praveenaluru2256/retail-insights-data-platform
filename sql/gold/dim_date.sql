-- =============================================================
-- Gold table DDL: retail_insights.gold.dim_date  (dimension: calendar 2020-01-01 to 2030-12-31 (+ -1 unknown))
-- Loaded by: notebooks/gold/dim_date.py -> get_increment_gold(...) from generated
-- Run      : once, in the Databricks SQL Editor (never from a notebook): the CREATE TABLE, then the
--            data-quality MERGE at the end (rules -> metadata.dq_rules)
-- Key      : DATE_KEY
-- Load     : the silver rows with LH_BATCH_ID > object_state.watermark (layer GOLD), MERGE on the key
-- Layout   : business columns first (for Power BI), then 5 LH columns
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.gold.dim_date (
  `DATE_KEY` INT NOT NULL COMMENT 'yyyyMMdd, e.g. 20261227; -1 = unknown',
  `DATE` DATE COMMENT 'Calendar date',
  `YEAR` INT COMMENT 'Year',
  `QUARTER` INT COMMENT 'Quarter 1-4',
  `MONTH` INT COMMENT 'Month 1-12',
  `MONTH_NAME` STRING COMMENT 'January ... December',
  `YEAR_MONTH` STRING COMMENT 'yyyy-MM',
  `WEEK_OF_YEAR` INT COMMENT 'ISO week',
  `DAY_OF_MONTH` INT COMMENT '1-31',
  `DAY_OF_WEEK` INT COMMENT '1 = Sunday ... 7 = Saturday',
  `DAY_NAME` STRING COMMENT 'Sunday ... Saturday',
  `IS_WEEKEND` BOOLEAN COMMENT 'Saturday or Sunday',
  `IS_MONTH_END` BOOLEAN COMMENT 'Last day of the month',
  `LH_SOURCE_BATCH_ID` INT COMMENT 'Highest silver LH_BATCH_ID the row was built from (lineage)',
  `LH_ROW_HASH` STRING NOT NULL COMMENT 'MD5 of the gold business columns (change detection)',
  `LH_BATCH_ID` INT COMMENT '5-digit batch of the gold run that last changed the row (metadata.batch_log)',
  `LH_CREATED_DTS` TIMESTAMP COMMENT 'When the row was inserted into gold',
  `LH_UPDATED_DTS` TIMESTAMP COMMENT 'When the row was last changed in gold',
  CONSTRAINT pk_gold_dim_date PRIMARY KEY (DATE_KEY)
)
CLUSTER BY (DATE_KEY)
COMMENT 'Gold dimension: calendar 2020-01-01 to 2030-12-31 (+ -1 unknown)'
TBLPROPERTIES ('retail_insights.layer' = 'gold', 'retail_insights.gold_type' = 'dimension',
               'delta.enableChangeDataFeed' = 'true');

-- =============================================================
-- Data-quality rules for this table -> retail_insights.metadata.dq_rules (3 rules).
-- Checked by notebooks/gold/dim_date.py (tests/validation/gold_checks.py) -> metadata.dq_results.
-- =============================================================
MERGE INTO retail_insights.metadata.dq_rules AS t
USING (
  SELECT rule_id, 'dim_date' AS object_name, 'retail_insights.gold.dim_date' AS target_table, rule_group, rule_type,
         CAST(column_name AS STRING) AS column_name, CAST(accepted_values AS ARRAY<STRING>) AS accepted_values,
         CAST(ref_table AS STRING) AS ref_table, CAST(ref_column AS STRING) AS ref_column,
         CAST(expression AS STRING) AS expression, CAST(threshold AS DOUBLE) AS threshold, severity, description
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_date.not_null.DATE_KEY', 'COLUMN', 'not_null', 'DATE_KEY', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'DATE_KEY is filled'),
    ('gold.dim_date.unique.DATE_KEY', 'COLUMN', 'unique', 'DATE_KEY', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per day'),
    ('gold.dim_date.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT datediff(make_date(2030, 12, 31), make_date(2020, 1, 1)) + 2', NULL, 'ERROR', 'every day 2020-2030 + the unknown day')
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
WHEN NOT MATCHED BY SOURCE AND t.object_name = 'dim_date' AND t.target_table = 'retail_insights.gold.dim_date' THEN DELETE;
