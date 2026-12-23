-- =============================================================
-- phase4_1_stage_design_checks.sql
-- Purpose : Validate Phase 4.1 (stage schema, object_config upgrade, stage tables)
-- Where   : Databricks SQL Editor (Serverless Starter Warehouse)
-- =============================================================

-- 1. Schemas: bronze, default, gold, landing, metadata, silver + 8 stage schemas (one per system of record):
--    stage_adyen, stage_manhattan_wms, stage_oracle_xstore, stage_salesforce, stage_salesforce_mc,
--    stage_sap_ariba, stage_sap_s4hana, stage_workday   (no plain 'stage' schema)
SELECT schema_name FROM retail_insights.information_schema.schemata
WHERE schema_name <> 'information_schema' ORDER BY schema_name;

-- 2. object_config upgraded: every active object has source_system, delivery_mode, stage_table, change_ts_columns
--    stage_table = stage_<lower(source_system)>.<object>; delivery_mode = INCREMENTAL for all 10 today
SELECT object_id, object_name, source_system, delivery_mode, stage_table, change_ts_columns,
       stage_table = concat('stage_', lower(source_system), '.', object_name) AS stage_table_ok
FROM retail_insights.metadata.object_config
WHERE is_active
ORDER BY load_order, object_id;

-- 2b. Exactly the 8 stage schemas, each matching a source system (expect 8 rows, all has_config = true)
SELECT s.schema_name,
       EXISTS (SELECT 1 FROM retail_insights.metadata.object_config c
               WHERE concat('stage_', lower(c.source_system)) = s.schema_name) AS has_config
FROM retail_insights.information_schema.schemata s
WHERE s.schema_name LIKE 'stage\\_%'
ORDER BY s.schema_name;

-- 3. Ten stage tables, each with business columns + exactly 11 LH columns (all names UPPER CASE)
--    Expected business columns (standard applied: no updated_at / cdc_op / cdc_ts; with
--    SYSTEMMODIFIEDDATE + LASTMODIFIEDDATE): suppliers 12, stores 14, promotions 11, products 14,
--    customers 17, orders 15, order_items 11, payments 10, returns 13, inventory 10
SELECT table_name,
       count_if(NOT startswith(lower(column_name), 'lh_')) AS business_columns,
       count_if(startswith(lower(column_name), 'lh_'))     AS lh_columns,
       count_if(NOT startswith(lower(column_name), 'lh_') AND data_type <> 'STRING') AS non_string_business_cols
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%'
GROUP BY table_name
ORDER BY table_name;

-- 4. LH columns are positions 0-10 in every stage table (expect 0 rows)
SELECT table_name, column_name, ordinal_position
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%' AND startswith(lower(column_name), 'lh_') AND ordinal_position > 10;

-- 5. Column layout of stage_salesforce.customers: 11 LH columns, then CUSTOMER_ID ... and the column
--    standard at the end: CREATED_AT, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE (LH_BATCH_ID INT)
SELECT ordinal_position, column_name, data_type
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%' AND table_name = 'customers'
ORDER BY ordinal_position;

-- 6. Matches sql/stage/01_create_stage_tables.sql (generated): LH_BATCH_ID is INT, every other
--    business column STRING (expect 0 rows)
SELECT table_schema, table_name, column_name, data_type
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%'
  AND ((upper(column_name) = 'LH_BATCH_ID' AND data_type <> 'INT')
    OR (NOT startswith(lower(column_name), 'lh_') AND data_type <> 'STRING'));

-- 7. Row counts (0 right after setup; loaded by Phase 4.3)
SELECT 'customers' AS stage_table, count(*) AS rows FROM retail_insights.stage_salesforce.customers
UNION ALL SELECT 'orders', count(*) FROM retail_insights.stage_oracle_xstore.orders;

-- 9. Every stage column name is UPPER CASE (expect 0 rows)
SELECT table_schema, table_name, column_name
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%' AND column_name <> upper(column_name);

-- 10. Excluded columns (object_config.excluded_columns, e.g. customers.loyalty_tier) exist in no table of
--     the catalog - stage, bronze, silver or gold (expect 0 rows)
SELECT c.table_schema, c.table_name, c.column_name
FROM retail_insights.information_schema.columns c
JOIN (SELECT upper(col) AS col FROM retail_insights.metadata.object_config
      LATERAL VIEW explode(excluded_columns) e AS col) x
  ON upper(c.column_name) = x.col
WHERE c.table_schema <> 'information_schema';
