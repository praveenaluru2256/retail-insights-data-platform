-- =============================================================
-- 02_seed_object_config.sql
-- Purpose : Register the 10 retail source objects and initialise their state
-- Safe to re-run: yes (MERGE). Re-running updates config; it never resets state.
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
-- Landing (S3 bucket = volume): raw/<system>/<object>.<ext>, e.g. raw/salesforce/customers.csv
--   landing_subpath = raw/<lower(source_system)>, file_name_regex = ^<object>\.<format>$
-- excluded_columns = source columns never loaded (customers.loyalty_tier was removed from the model, ADR-021)
--   loaded files -> archive/<system>/YYYY/MM/DD/, rejected files -> error/<system>/YYYY/MM/DD/ (processing date)
--
-- stage_table   = stage_<system_of_record>.<object>  (e.g. stage_salesforce.customers)
-- delivery_mode = INCREMENTAL for every table: the first delivery (baseline) holds every row,
--   later ones only new / changed / deleted rows (CDC).
-- watermark_column = delta column of each table: SYSTEMMODIFIEDDATE (when the source system changed the row)
--   or LASTMODIFIEDDATE (when the record was last modified). The stage notebook reads it from here:
--   get_increment_stage loads only rows WHERE epoch(<watermark_column>) > object_state.last_watermark_epoch
--   and stores the new max (epoch seconds) in object_state.last_watermark_epoch, and the column in
--   object_state.last_watermark_column.
--   To switch a table that already has a watermark, see docs/stage-layer.md "Changing the delta column"
--   (the load stops until the watermark is reset, so no rows are skipped).
--   customers uses SYSTEMMODIFIEDDATE; the other 9 tables use LASTMODIFIEDDATE.
-- =============================================================

MERGE INTO retail_insights.metadata.object_config AS t
USING (
  SELECT * FROM VALUES
  -- id, name, source_system, format, options, pks, watermark, bronze, silver, gold, scd, order, description, delivery_mode, excluded_columns
  (1,  'suppliers',   'SAP_ARIBA',     'csv',     map('header','true'),           array('supplier_id'),             'LASTMODIFIEDDATE', 'bronze.suppliers',   'silver.suppliers',   'gold.dim_supplier',  'SCD1', 10, 'Product suppliers', 'INCREMENTAL', NULL),
  (2,  'stores',      'WORKDAY',       'csv',     map('header','true'),           array('store_id'),                'LASTMODIFIEDDATE', 'bronze.stores',      'silver.stores',      'gold.dim_store',     'SCD1', 10, 'Physical and online stores', 'INCREMENTAL', NULL),
  (3,  'promotions',  'SALESFORCE_MC', 'json',    map('multiLine','false'),       array('promotion_id'),            'LASTMODIFIEDDATE', 'bronze.promotions',  'silver.promotions',  'gold.dim_promotion', 'SCD1', 10, 'Marketing promotions', 'INCREMENTAL', NULL),
  (4,  'products',    'SAP_S4HANA',    'json',    map('multiLine','false'),       array('product_id'),              'LASTMODIFIEDDATE', 'bronze.products',    'silver.products',    'gold.dim_product',   'SCD2', 20, 'Product catalogue (price history kept as SCD2)', 'INCREMENTAL', NULL),
  (5,  'customers',   'SALESFORCE',    'csv',     map('header','true'),           array('customer_id'),             'SYSTEMMODIFIEDDATE', 'bronze.customers',   'silver.customers',   'gold.dim_customer',  'SCD2', 20, 'Customers (address history kept as SCD2)', 'INCREMENTAL', array('loyalty_tier')),
  (6,  'orders',      'ORACLE_XSTORE', 'parquet', map('mergeSchema','false'),     array('order_id'),                'LASTMODIFIEDDATE', 'bronze.orders',      'silver.orders',      'gold.fact_sales',    'FACT', 30, 'Order headers', 'INCREMENTAL', NULL),
  (7,  'order_items', 'ORACLE_XSTORE', 'parquet', map('mergeSchema','false'),     array('order_item_id'),           'LASTMODIFIEDDATE', 'bronze.order_items', 'silver.order_items', 'gold.fact_sales',    'FACT', 30, 'Order lines', 'INCREMENTAL', NULL),
  (8,  'payments',    'ADYEN',         'csv',     map('header','true'),           array('payment_id'),              'LASTMODIFIEDDATE', 'bronze.payments',    'silver.payments',    'gold.fact_payments', 'FACT', 30, 'Payments, one per order', 'INCREMENTAL', NULL),
  (9,  'returns',     'ORACLE_XSTORE', 'json',    map('multiLine','false'),       array('return_id'),               'LASTMODIFIEDDATE', 'bronze.returns',     'silver.returns',     'gold.fact_returns',  'FACT', 40, 'Returned order lines', 'INCREMENTAL', NULL),
  (10, 'inventory',   'MANHATTAN_WMS', 'csv',     map('header','true'),           array('store_id','product_id'),   'LASTMODIFIEDDATE', 'bronze.inventory',   'silver.inventory',   'gold.fact_inventory_snapshot', 'FACT', 40, 'Stock on hand per store and product', 'INCREMENTAL', NULL)
  AS s(object_id, object_name, source_system, source_format, source_options, primary_keys, watermark_column,
       bronze_table, silver_table, gold_table, gold_scd_type, load_order, description, delivery_mode,
       excluded_columns)
) AS s
ON t.object_id = s.object_id
WHEN MATCHED THEN UPDATE SET
  t.object_name = s.object_name, t.source_system = s.source_system,
  t.source_format = s.source_format, t.source_options = s.source_options,
  t.landing_subpath = concat('raw/', lower(s.source_system)),
  t.file_name_regex = concat('^', s.object_name, '\\.', s.source_format, '$'),
  t.primary_keys = s.primary_keys, t.watermark_column = s.watermark_column,
  t.bronze_table = s.bronze_table, t.silver_table = s.silver_table, t.gold_table = s.gold_table,
  t.gold_scd_type = s.gold_scd_type, t.load_order = s.load_order, t.description = s.description,
  t.delivery_mode = s.delivery_mode, t.stage_table = concat('stage_', lower(s.source_system), '.', s.object_name),
  t.change_ts_columns = array('SYSTEMMODIFIEDDATE', 'LASTMODIFIEDDATE', 'cdc_ts', 'updated_at'), t.excluded_columns = s.excluded_columns,
  t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  object_id, object_name, source_system, source_format, source_options, landing_subpath, file_name_regex,
  primary_keys, watermark_column, cdc_op_column, cdc_delete_value, bronze_table, silver_table, gold_table,
  gold_scd_type, load_order, is_active, max_retries, retry_delay_seconds, notify_on_failure,
  notification_recipients, dq_enabled, description, created_at, updated_at,
  delivery_mode, stage_table, change_ts_columns, excluded_columns
) VALUES (
  s.object_id, s.object_name, s.source_system, s.source_format, s.source_options,
  concat('raw/', lower(s.source_system)),
  concat('^', s.object_name, '\\.', s.source_format, '$'),
  s.primary_keys, s.watermark_column, 'cdc_op', 'D', s.bronze_table, s.silver_table, s.gold_table,
  s.gold_scd_type, s.load_order, true, 2, 30, true,
  array('data-team@example.com'), true, s.description, current_timestamp(), current_timestamp(),
  s.delivery_mode, concat('stage_', lower(s.source_system), '.', s.object_name), array('SYSTEMMODIFIEDDATE', 'LASTMODIFIEDDATE', 'cdc_ts', 'updated_at'),
  s.excluded_columns
);

-- Initialise state for any object that has none yet (never overwrites progress)
INSERT INTO retail_insights.metadata.object_state
  (object_id, last_processed_load_date, last_watermark_value, last_load_type,
   last_run_id, last_status, last_success_at, consecutive_failures, updated_at)
SELECT c.object_id, NULL, NULL, NULL, NULL, 'NEVER_RUN', NULL, 0, current_timestamp()
FROM retail_insights.metadata.object_config c
LEFT ANTI JOIN retail_insights.metadata.object_state s ON c.object_id = s.object_id;
