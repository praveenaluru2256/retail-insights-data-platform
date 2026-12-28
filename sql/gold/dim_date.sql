-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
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
  -- dq_rules is UPPER CASE metadata: column names, rule ids, rule types, object and table names
  SELECT upper(rule_id) AS RULE_ID, 'DIM_DATE' AS OBJECT_NAME, 'RETAIL_INSIGHTS.GOLD.DIM_DATE' AS TARGET_TABLE,
         upper(rule_group) AS RULE_GROUP, upper(rule_type) AS RULE_TYPE,
         upper(CAST(column_name AS STRING)) AS COLUMN_NAME, CAST(accepted_values AS ARRAY<STRING>) AS ACCEPTED_VALUES,
         upper(CAST(ref_table AS STRING)) AS REF_TABLE, upper(CAST(ref_column AS STRING)) AS REF_COLUMN,
         CAST(expression AS STRING) AS EXPRESSION, CAST(threshold AS DOUBLE) AS THRESHOLD, upper(severity) AS SEVERITY,
         upper(description) AS DESCRIPTION
  FROM VALUES
    -- rule_id, rule_group, rule_type, column_name, accepted_values, ref_table, ref_column, expression, threshold, severity, description
    ('gold.dim_date.not_null.DATE_KEY', 'COLUMN', 'not_null', 'DATE_KEY', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'DATE_KEY is filled'),
    ('gold.dim_date.unique.DATE_KEY', 'COLUMN', 'unique', 'DATE_KEY', NULL, NULL, NULL, NULL, NULL, 'ERROR', 'one row per day'),
    ('gold.dim_date.row_count_match', 'RECONCILIATION', 'row_count_match', NULL, NULL, NULL, NULL, 'SELECT datediff(make_date(2030, 12, 31), make_date(2020, 1, 1)) + 2', NULL, 'ERROR', 'every day 2020-2030 + the unknown day')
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
WHEN NOT MATCHED BY SOURCE AND t.OBJECT_NAME = 'DIM_DATE' AND t.TARGET_TABLE = 'RETAIL_INSIGHTS.GOLD.DIM_DATE' THEN DELETE;
