-- =============================================================
-- 02_seed_object_config.sql
-- Purpose : Register the retail objects per layer (STAGE, BRONZE, SILVER: 10 source objects; GOLD: 10 gold tables)
--           and initialise their state
-- Safe to re-run: yes (MERGE). Re-running updates config; it never resets state or the last execution.
--
-- source_system = the system of record that owns the data (lands in LH_SOURCE_SYSTEM):
--   SALESFORCE     CRM - customer master
--   SALESFORCE_MC  Salesforce Marketing Cloud - promotions / campaigns
--   SAP_S4HANA     ERP - product master
--   SAP_ARIBA      procurement - supplier master
--   WORKDAY        HR / organisation - stores and store managers
--   ORACLE_XSTORE  point of sale - orders, order lines, returns
--   ADYEN          payment gateway - payments
--   MANHATTAN_WMS  warehouse management - inventory
--   RETAIL_INSIGHTS  gold: built by this platform from silver
--
-- One row per object and layer, key (object_id, layer):
--   STAGE   source_location = landing folder raw/<system> (files <object>_<YYYYMMDD>.<source_format>),
--           target_table = stage_<system>.<object>, delta_column = SYSTEMMODIFIEDDATE (customers) or LASTMODIFIEDDATE:
--           stage loads only rows with epoch ms(delta column) > object_state.watermark
--   BRONZE  source_location = the stage table, target_table = bronze_<system>.<object>, delta_column = LH_LOADED_DTS:
--           bronze merges the stage batches with epoch ms(LH_LOADED_DTS) > object_state.watermark, oldest first
--   SILVER  source_location = the bronze table, target_table = silver_<system>.<object>,
--           delta_column = _commit_version: silver reads the bronze Change Data Feed, commits after
--           object_state.watermark (the last bronze commit version loaded); scd_type = 2 (history: customers,
--           products, stores) or 1 (latest value)
--   GOLD    object_id 101+, source_location = the main silver table, target_table = gold.<table>,
--           delta_column = LH_BATCH_ID (silver batch); scd_type = 2 / 1 for dimensions, NULL for facts
--   business_key: the MERGE key and uniqueness key of the object.
--   last_run_id, last_execution_status are written by the pipelines after each run (this MERGE never touches
--   them). Set last_execution_status = 'RELOAD' by hand to rebuild that layer's table on its next run.
--   Switching a stage delta column that already has a watermark: docs/stage-layer.md "Changing the delta column".
-- =============================================================

MERGE INTO retail_insights.metadata.object_config AS t
USING (
  SELECT * FROM VALUES
  -- object_id, object_name, layer, source_system, source_format, source_location, target_table, business_key, scd_type, delta_column
  (1, 'suppliers', 'STAGE', 'SAP_ARIBA', 'csv', 'raw/sap_ariba', 'retail_insights.stage_sap_ariba.suppliers', 'SUPPLIER_ID', NULL, 'LASTMODIFIEDDATE'),
  (2, 'stores', 'STAGE', 'WORKDAY', 'csv', 'raw/workday', 'retail_insights.stage_workday.stores', 'STORE_ID', NULL, 'LASTMODIFIEDDATE'),
  (3, 'promotions', 'STAGE', 'SALESFORCE_MC', 'json', 'raw/salesforce_mc', 'retail_insights.stage_salesforce_mc.promotions', 'PROMOTION_ID', NULL, 'LASTMODIFIEDDATE'),
  (4, 'products', 'STAGE', 'SAP_S4HANA', 'json', 'raw/sap_s4hana', 'retail_insights.stage_sap_s4hana.products', 'PRODUCT_ID', NULL, 'LASTMODIFIEDDATE'),
  (5, 'customers', 'STAGE', 'SALESFORCE', 'csv', 'raw/salesforce', 'retail_insights.stage_salesforce.customers', 'CUSTOMER_ID', NULL, 'SYSTEMMODIFIEDDATE'),
  (6, 'orders', 'STAGE', 'ORACLE_XSTORE', 'parquet', 'raw/oracle_xstore', 'retail_insights.stage_oracle_xstore.orders', 'ORDER_ID', NULL, 'LASTMODIFIEDDATE'),
  (7, 'order_items', 'STAGE', 'ORACLE_XSTORE', 'parquet', 'raw/oracle_xstore', 'retail_insights.stage_oracle_xstore.order_items', 'ORDER_ITEM_ID', NULL, 'LASTMODIFIEDDATE'),
  (8, 'payments', 'STAGE', 'ADYEN', 'csv', 'raw/adyen', 'retail_insights.stage_adyen.payments', 'PAYMENT_ID', NULL, 'LASTMODIFIEDDATE'),
  (9, 'returns', 'STAGE', 'ORACLE_XSTORE', 'json', 'raw/oracle_xstore', 'retail_insights.stage_oracle_xstore.returns', 'RETURN_ID', NULL, 'LASTMODIFIEDDATE'),
  (10, 'inventory', 'STAGE', 'MANHATTAN_WMS', 'csv', 'raw/manhattan_wms', 'retail_insights.stage_manhattan_wms.inventory', 'STORE_ID,PRODUCT_ID', NULL, 'LASTMODIFIEDDATE'),
  (1, 'suppliers', 'BRONZE', 'SAP_ARIBA', 'delta', 'retail_insights.stage_sap_ariba.suppliers', 'retail_insights.bronze_sap_ariba.suppliers', 'SUPPLIER_ID', NULL, 'LH_LOADED_DTS'),
  (2, 'stores', 'BRONZE', 'WORKDAY', 'delta', 'retail_insights.stage_workday.stores', 'retail_insights.bronze_workday.stores', 'STORE_ID', NULL, 'LH_LOADED_DTS'),
  (3, 'promotions', 'BRONZE', 'SALESFORCE_MC', 'delta', 'retail_insights.stage_salesforce_mc.promotions', 'retail_insights.bronze_salesforce_mc.promotions', 'PROMOTION_ID', NULL, 'LH_LOADED_DTS'),
  (4, 'products', 'BRONZE', 'SAP_S4HANA', 'delta', 'retail_insights.stage_sap_s4hana.products', 'retail_insights.bronze_sap_s4hana.products', 'PRODUCT_ID', NULL, 'LH_LOADED_DTS'),
  (5, 'customers', 'BRONZE', 'SALESFORCE', 'delta', 'retail_insights.stage_salesforce.customers', 'retail_insights.bronze_salesforce.customers', 'CUSTOMER_ID', NULL, 'LH_LOADED_DTS'),
  (6, 'orders', 'BRONZE', 'ORACLE_XSTORE', 'delta', 'retail_insights.stage_oracle_xstore.orders', 'retail_insights.bronze_oracle_xstore.orders', 'ORDER_ID', NULL, 'LH_LOADED_DTS'),
  (7, 'order_items', 'BRONZE', 'ORACLE_XSTORE', 'delta', 'retail_insights.stage_oracle_xstore.order_items', 'retail_insights.bronze_oracle_xstore.order_items', 'ORDER_ITEM_ID', NULL, 'LH_LOADED_DTS'),
  (8, 'payments', 'BRONZE', 'ADYEN', 'delta', 'retail_insights.stage_adyen.payments', 'retail_insights.bronze_adyen.payments', 'PAYMENT_ID', NULL, 'LH_LOADED_DTS'),
  (9, 'returns', 'BRONZE', 'ORACLE_XSTORE', 'delta', 'retail_insights.stage_oracle_xstore.returns', 'retail_insights.bronze_oracle_xstore.returns', 'RETURN_ID', NULL, 'LH_LOADED_DTS'),
  (10, 'inventory', 'BRONZE', 'MANHATTAN_WMS', 'delta', 'retail_insights.stage_manhattan_wms.inventory', 'retail_insights.bronze_manhattan_wms.inventory', 'STORE_ID,PRODUCT_ID', NULL, 'LH_LOADED_DTS'),
  (1, 'suppliers', 'SILVER', 'SAP_ARIBA', 'delta', 'retail_insights.bronze_sap_ariba.suppliers', 'retail_insights.silver_sap_ariba.suppliers', 'SUPPLIER_ID', 1, '_commit_version'),
  (2, 'stores', 'SILVER', 'WORKDAY', 'delta', 'retail_insights.bronze_workday.stores', 'retail_insights.silver_workday.stores', 'STORE_ID', 2, '_commit_version'),
  (3, 'promotions', 'SILVER', 'SALESFORCE_MC', 'delta', 'retail_insights.bronze_salesforce_mc.promotions', 'retail_insights.silver_salesforce_mc.promotions', 'PROMOTION_ID', 1, '_commit_version'),
  (4, 'products', 'SILVER', 'SAP_S4HANA', 'delta', 'retail_insights.bronze_sap_s4hana.products', 'retail_insights.silver_sap_s4hana.products', 'PRODUCT_ID', 2, '_commit_version'),
  (5, 'customers', 'SILVER', 'SALESFORCE', 'delta', 'retail_insights.bronze_salesforce.customers', 'retail_insights.silver_salesforce.customers', 'CUSTOMER_ID', 2, '_commit_version'),
  (6, 'orders', 'SILVER', 'ORACLE_XSTORE', 'delta', 'retail_insights.bronze_oracle_xstore.orders', 'retail_insights.silver_oracle_xstore.orders', 'ORDER_ID', 1, '_commit_version'),
  (7, 'order_items', 'SILVER', 'ORACLE_XSTORE', 'delta', 'retail_insights.bronze_oracle_xstore.order_items', 'retail_insights.silver_oracle_xstore.order_items', 'ORDER_ITEM_ID', 1, '_commit_version'),
  (8, 'payments', 'SILVER', 'ADYEN', 'delta', 'retail_insights.bronze_adyen.payments', 'retail_insights.silver_adyen.payments', 'PAYMENT_ID', 1, '_commit_version'),
  (9, 'returns', 'SILVER', 'ORACLE_XSTORE', 'delta', 'retail_insights.bronze_oracle_xstore.returns', 'retail_insights.silver_oracle_xstore.returns', 'RETURN_ID', 1, '_commit_version'),
  (10, 'inventory', 'SILVER', 'MANHATTAN_WMS', 'delta', 'retail_insights.bronze_manhattan_wms.inventory', 'retail_insights.silver_manhattan_wms.inventory', 'STORE_ID,PRODUCT_ID', 1, '_commit_version'),
  (101, 'dim_date', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'generated', 'retail_insights.gold.dim_date', 'DATE_KEY', NULL, 'LH_BATCH_ID'),
  (102, 'dim_customer', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_salesforce.customers', 'retail_insights.gold.dim_customer', 'CUSTOMER_SK', 2, 'LH_BATCH_ID'),
  (103, 'dim_product', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_sap_s4hana.products', 'retail_insights.gold.dim_product', 'PRODUCT_SK', 2, 'LH_BATCH_ID'),
  (104, 'dim_store', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_workday.stores', 'retail_insights.gold.dim_store', 'STORE_SK', 2, 'LH_BATCH_ID'),
  (105, 'dim_supplier', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_sap_ariba.suppliers', 'retail_insights.gold.dim_supplier', 'SUPPLIER_SK', 1, 'LH_BATCH_ID'),
  (106, 'dim_promotion', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_salesforce_mc.promotions', 'retail_insights.gold.dim_promotion', 'PROMOTION_SK', 1, 'LH_BATCH_ID'),
  (111, 'fact_sales', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_oracle_xstore.order_items', 'retail_insights.gold.fact_sales', 'ORDER_ITEM_ID', NULL, 'LH_BATCH_ID'),
  (112, 'fact_payments', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_adyen.payments', 'retail_insights.gold.fact_payments', 'PAYMENT_ID', NULL, 'LH_BATCH_ID'),
  (113, 'fact_returns', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_oracle_xstore.returns', 'retail_insights.gold.fact_returns', 'RETURN_ID', NULL, 'LH_BATCH_ID'),
  (114, 'fact_inventory_snapshot', 'GOLD', 'RETAIL_INSIGHTS', 'delta', 'retail_insights.silver_manhattan_wms.inventory', 'retail_insights.gold.fact_inventory_snapshot', 'STORE_ID,PRODUCT_ID', NULL, 'LH_BATCH_ID')
  AS s(object_id, object_name, layer, source_system, source_format, source_location, target_table, business_key, scd_type, delta_column)
) AS s
ON t.object_id = s.object_id AND t.layer = s.layer
WHEN MATCHED THEN UPDATE SET
  t.object_name = s.object_name, t.source_system = s.source_system, t.source_format = s.source_format,
  t.source_location = s.source_location, t.target_table = s.target_table, t.business_key = s.business_key,
  t.scd_type = s.scd_type, t.delta_column = s.delta_column, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (object_id, object_name, layer, source_system, source_format, source_location, target_table,
  business_key, scd_type, delta_column, is_active, updated_at, delivery_mode, last_run_id, last_execution_status)
VALUES (s.object_id, s.object_name, s.layer, s.source_system, s.source_format, s.source_location, s.target_table,
  s.business_key, s.scd_type, s.delta_column, true, current_timestamp(), 'INCREMENTAL', NULL, NULL);

-- Initialise the state of every object and layer that has none yet (never overwrites progress)
INSERT INTO retail_insights.metadata.object_state
  (object_id, object_name, layer, delta_column, watermark, last_load_date,
   last_loaded_run_id, last_success_at, consecutive_failures, updated_at)
SELECT c.object_id, c.object_name, c.layer, c.delta_column, NULL, NULL, NULL, NULL, 0, current_timestamp()
FROM retail_insights.metadata.object_config c
LEFT ANTI JOIN retail_insights.metadata.object_state s ON c.object_id = s.object_id AND c.layer = s.layer;
