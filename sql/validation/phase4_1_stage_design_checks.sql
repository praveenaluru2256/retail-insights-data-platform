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
SELECT object_id, object_name, source_system, delivery_mode, stage_table, change_ts_columns
FROM retail_insights.metadata.object_config
WHERE is_active
ORDER BY load_order, object_id;

-- 3. Ten stage tables, each with business columns + exactly 9 LH columns
--    Expected business columns (standard applied: no updated_at / cdc_op / cdc_ts; with
--    systemmodifieddate + lastmodifieddate): suppliers 12, stores 14, promotions 11, products 14,
--    customers 17, orders 15, order_items 11, payments 10, returns 13, inventory 10
SELECT table_name,
       count_if(NOT startswith(column_name, 'lh_')) AS business_columns,
       count_if(startswith(column_name, 'lh_'))     AS lh_columns,
       count_if(NOT startswith(column_name, 'lh_') AND data_type <> 'STRING') AS non_string_business_cols
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%'
GROUP BY table_name
ORDER BY table_name;

-- 4. LH columns are positions 0-8 in every stage table (expect 0 rows)
SELECT table_name, column_name, ordinal_position
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%' AND startswith(column_name, 'lh_') AND ordinal_position > 8;

-- 5. Column layout of stage_salesforce.customers: 9 LH columns, then customer_id ...
SELECT ordinal_position, column_name, data_type
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%' AND table_name = 'customers'
ORDER BY ordinal_position;

-- 6. Row counts (0 right after setup; loaded by Phase 4.3)
SELECT 'customers' AS stage_table, count(*) AS rows FROM retail_insights.stage_salesforce.customers
UNION ALL SELECT 'orders', count(*) FROM retail_insights.stage_oracle_xstore.orders;
