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
--
-- Columns: object_id, object_name, source_system, source_format, delta_column, is_active, updated_at,
--          delivery_mode, last_run_id, last_layer, last_execution_status
--   delta_column = delta column per table: SYSTEMMODIFIEDDATE (when the source system changed the row) or
--     LASTMODIFIEDDATE (when the record was last modified). Stage loads only rows with
--     epoch ms(<delta_column>) > object_state.watermark. customers uses SYSTEMMODIFIEDDATE, the other
--     9 tables LASTMODIFIEDDATE. Switching a table that already has a watermark: docs/stage-layer.md
--     "Changing the delta column" (the load stops until the watermark is reset, so no rows are skipped).
--   last_run_id, last_layer, last_execution_status are written by the pipelines after each run (this MERGE never touches
--     them). Set last_execution_status = 'RELOAD' by hand to reload a table on its next run.
--   Derived, not stored: stage table = stage_<lower(source_system)>.<object_name>; files = raw/<lower(source_system)>/
--     <object_name>_<YYYYMMDD>.<source_format>.
-- =============================================================

MERGE INTO retail_insights.metadata.object_config AS t
USING (
  SELECT * FROM VALUES
  -- object_id, object_name, source_system, source_format, delta_column, delivery_mode
  (1,  'suppliers',   'SAP_ARIBA',     'csv',     'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (2,  'stores',      'WORKDAY',       'csv',     'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (3,  'promotions',  'SALESFORCE_MC', 'json',    'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (4,  'products',    'SAP_S4HANA',    'json',    'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (5,  'customers',   'SALESFORCE',    'csv',     'SYSTEMMODIFIEDDATE', 'INCREMENTAL'),
  (6,  'orders',      'ORACLE_XSTORE', 'parquet', 'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (7,  'order_items', 'ORACLE_XSTORE', 'parquet', 'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (8,  'payments',    'ADYEN',         'csv',     'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (9,  'returns',     'ORACLE_XSTORE', 'json',    'LASTMODIFIEDDATE',   'INCREMENTAL'),
  (10, 'inventory',   'MANHATTAN_WMS', 'csv',     'LASTMODIFIEDDATE',   'INCREMENTAL')
  AS s(object_id, object_name, source_system, source_format, delta_column, delivery_mode)
) AS s
ON t.object_id = s.object_id
WHEN MATCHED THEN UPDATE SET
  t.object_name = s.object_name, t.source_system = s.source_system, t.source_format = s.source_format,
  t.delta_column = s.delta_column, t.delivery_mode = s.delivery_mode, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (object_id, object_name, source_system, source_format, delta_column, is_active,
  updated_at, delivery_mode, last_run_id, last_layer, last_execution_status)
VALUES (s.object_id, s.object_name, s.source_system, s.source_format, s.delta_column, true,
  current_timestamp(), s.delivery_mode, NULL, NULL, NULL);

-- Initialise the STAGE state of any object that has none yet (never overwrites progress).
-- Bronze / silver / gold rows are added by their loads (or their own seed) when those layers exist.
INSERT INTO retail_insights.metadata.object_state
  (object_id, object_name, layer, delta_column, watermark, last_load_date,
   last_loaded_run_id, last_success_at, consecutive_failures, updated_at)
SELECT c.object_id, c.object_name, 'STAGE', c.delta_column, NULL, NULL, NULL, NULL, 0, current_timestamp()
FROM retail_insights.metadata.object_config c
LEFT ANTI JOIN retail_insights.metadata.object_state s ON c.object_id = s.object_id AND s.layer = 'STAGE';
