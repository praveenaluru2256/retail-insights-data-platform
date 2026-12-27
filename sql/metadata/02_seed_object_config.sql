-- =============================================================
-- 02_seed_object_config.sql
-- Purpose : Register the 10 retail source objects per layer (STAGE, BRONZE) and initialise their state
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
--
-- One row per object and layer, key (object_id, layer):
--   STAGE   source_location = landing folder raw/<system> (files <object>_<YYYYMMDD>.<source_format>),
--           target_table = stage_<system>.<object>, delta_column = SYSTEMMODIFIEDDATE (customers) or LASTMODIFIEDDATE:
--           stage loads only rows with epoch ms(delta column) > object_state.watermark
--   BRONZE  source_location = the stage table, target_table = bronze_<system>.<object>, delta_column = LH_LOADED_DTS:
--           bronze merges the stage rows loaded after object_state.watermark (epoch ms), batch by batch
--   business_key: the MERGE key and uniqueness key of the object.
--   last_run_id, last_execution_status are written by the pipelines after each run (this MERGE never touches
--   them). Set last_execution_status = 'RELOAD' by hand to rebuild that layer's table on its next run.
--   Switching a stage delta column that already has a watermark: docs/stage-layer.md "Changing the delta column".
-- =============================================================

MERGE INTO retail_insights.metadata.object_config AS t
USING (
  SELECT * FROM VALUES
  -- object_id, object_name, layer, source_system, source_format, source_location, target_table, business_key, delta_column
  (1 , 'suppliers'  , 'STAGE',  'SAP_ARIBA'    , 'csv'    , 'raw/sap_ariba', 'retail_insights.stage_sap_ariba.suppliers', 'SUPPLIER_ID', 'LASTMODIFIEDDATE'),
  (2 , 'stores'     , 'STAGE',  'WORKDAY'      , 'csv'    , 'raw/workday', 'retail_insights.stage_workday.stores', 'STORE_ID', 'LASTMODIFIEDDATE'),
  (3 , 'promotions' , 'STAGE',  'SALESFORCE_MC', 'json'   , 'raw/salesforce_mc', 'retail_insights.stage_salesforce_mc.promotions', 'PROMOTION_ID', 'LASTMODIFIEDDATE'),
  (4 , 'products'   , 'STAGE',  'SAP_S4HANA'   , 'json'   , 'raw/sap_s4hana', 'retail_insights.stage_sap_s4hana.products', 'PRODUCT_ID', 'LASTMODIFIEDDATE'),
  (5 , 'customers'  , 'STAGE',  'SALESFORCE'   , 'csv'    , 'raw/salesforce', 'retail_insights.stage_salesforce.customers', 'CUSTOMER_ID', 'SYSTEMMODIFIEDDATE'),
  (6 , 'orders'     , 'STAGE',  'ORACLE_XSTORE', 'parquet', 'raw/oracle_xstore', 'retail_insights.stage_oracle_xstore.orders', 'ORDER_ID', 'LASTMODIFIEDDATE'),
  (7 , 'order_items', 'STAGE',  'ORACLE_XSTORE', 'parquet', 'raw/oracle_xstore', 'retail_insights.stage_oracle_xstore.order_items', 'ORDER_ITEM_ID', 'LASTMODIFIEDDATE'),
  (8 , 'payments'   , 'STAGE',  'ADYEN'        , 'csv'    , 'raw/adyen', 'retail_insights.stage_adyen.payments', 'PAYMENT_ID', 'LASTMODIFIEDDATE'),
  (9 , 'returns'    , 'STAGE',  'ORACLE_XSTORE', 'json'   , 'raw/oracle_xstore', 'retail_insights.stage_oracle_xstore.returns', 'RETURN_ID', 'LASTMODIFIEDDATE'),
  (10, 'inventory'  , 'STAGE',  'MANHATTAN_WMS', 'csv'    , 'raw/manhattan_wms', 'retail_insights.stage_manhattan_wms.inventory', 'STORE_ID,PRODUCT_ID', 'LASTMODIFIEDDATE'),
  (1 , 'suppliers'  , 'BRONZE', 'SAP_ARIBA'    , 'delta',   'retail_insights.stage_sap_ariba.suppliers', 'retail_insights.bronze_sap_ariba.suppliers', 'SUPPLIER_ID', 'LH_LOADED_DTS'),
  (2 , 'stores'     , 'BRONZE', 'WORKDAY'      , 'delta',   'retail_insights.stage_workday.stores', 'retail_insights.bronze_workday.stores', 'STORE_ID', 'LH_LOADED_DTS'),
  (3 , 'promotions' , 'BRONZE', 'SALESFORCE_MC', 'delta',   'retail_insights.stage_salesforce_mc.promotions', 'retail_insights.bronze_salesforce_mc.promotions', 'PROMOTION_ID', 'LH_LOADED_DTS'),
  (4 , 'products'   , 'BRONZE', 'SAP_S4HANA'   , 'delta',   'retail_insights.stage_sap_s4hana.products', 'retail_insights.bronze_sap_s4hana.products', 'PRODUCT_ID', 'LH_LOADED_DTS'),
  (5 , 'customers'  , 'BRONZE', 'SALESFORCE'   , 'delta',   'retail_insights.stage_salesforce.customers', 'retail_insights.bronze_salesforce.customers', 'CUSTOMER_ID', 'LH_LOADED_DTS'),
  (6 , 'orders'     , 'BRONZE', 'ORACLE_XSTORE', 'delta',   'retail_insights.stage_oracle_xstore.orders', 'retail_insights.bronze_oracle_xstore.orders', 'ORDER_ID', 'LH_LOADED_DTS'),
  (7 , 'order_items', 'BRONZE', 'ORACLE_XSTORE', 'delta',   'retail_insights.stage_oracle_xstore.order_items', 'retail_insights.bronze_oracle_xstore.order_items', 'ORDER_ITEM_ID', 'LH_LOADED_DTS'),
  (8 , 'payments'   , 'BRONZE', 'ADYEN'        , 'delta',   'retail_insights.stage_adyen.payments', 'retail_insights.bronze_adyen.payments', 'PAYMENT_ID', 'LH_LOADED_DTS'),
  (9 , 'returns'    , 'BRONZE', 'ORACLE_XSTORE', 'delta',   'retail_insights.stage_oracle_xstore.returns', 'retail_insights.bronze_oracle_xstore.returns', 'RETURN_ID', 'LH_LOADED_DTS'),
  (10, 'inventory'  , 'BRONZE', 'MANHATTAN_WMS', 'delta',   'retail_insights.stage_manhattan_wms.inventory', 'retail_insights.bronze_manhattan_wms.inventory', 'STORE_ID,PRODUCT_ID', 'LH_LOADED_DTS')
  AS s(object_id, object_name, layer, source_system, source_format, source_location, target_table, business_key, delta_column)
) AS s
ON t.object_id = s.object_id AND t.layer = s.layer
WHEN MATCHED THEN UPDATE SET
  t.object_name = s.object_name, t.source_system = s.source_system, t.source_format = s.source_format,
  t.source_location = s.source_location, t.target_table = s.target_table, t.business_key = s.business_key,
  t.delta_column = s.delta_column, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (object_id, object_name, layer, source_system, source_format, source_location, target_table,
  business_key, delta_column, is_active, updated_at, delivery_mode, last_run_id, last_execution_status)
VALUES (s.object_id, s.object_name, s.layer, s.source_system, s.source_format, s.source_location, s.target_table,
  s.business_key, s.delta_column, true, current_timestamp(), 'INCREMENTAL', NULL, NULL);

-- Initialise the state of every object and layer that has none yet (never overwrites progress)
INSERT INTO retail_insights.metadata.object_state
  (object_id, object_name, layer, delta_column, watermark, last_load_date,
   last_loaded_run_id, last_success_at, consecutive_failures, updated_at)
SELECT c.object_id, c.object_name, c.layer, c.delta_column, NULL, NULL, NULL, NULL, 0, current_timestamp()
FROM retail_insights.metadata.object_config c
LEFT ANTI JOIN retail_insights.metadata.object_state s ON c.object_id = s.object_id AND c.layer = s.layer;
