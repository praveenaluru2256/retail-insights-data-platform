-- =============================================================
-- Stage table DDL: retail_insights.stage_sap_s4hana.products
-- Loaded by: notebooks/stage/stage_sap_s4hana/products.py -> get_increment_stage(df, 'products')
-- Run      : once, in the Databricks SQL Editor (never from a notebook)
-- Config   : metadata.object_config WHERE object_name = 'products' (keys, format, delta column, exclusions)
-- Layout   : 11 LH columns first, then 14 business columns (STRING, as delivered, UPPER CASE)
-- Change it: edit this file and run the matching ALTER TABLE in the SQL Editor (e.g. a new source
--            column: ALTER TABLE ... ADD COLUMNS (NEW_COL STRING)). The load stops on a column it does not know.
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.stage_sap_s4hana.products (
  `LH_ROW_ID` BIGINT COMMENT 'Record sequence number 1, 2, 3 ... unique within the table; continues across batches',
  `LH_BATCH_ID` INT COMMENT '5-digit batch number of the run that loaded the row (10001, 10002, ...); see metadata.batch_log',
  `LH_SOURCE_ROW_NUM` BIGINT COMMENT 'Row number inside the source file (1 = first data row)',
  `LH_SOURCE_SYSTEM` STRING COMMENT 'System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA',
  `LH_SOURCE_FILE_NAME` STRING COMMENT 'Source feed (object) the row came from, e.g. customers, products, orders',
  `LH_SRC_CHANGE_DTS` TIMESTAMP COMMENT 'When the record changed in the source (cdc_ts, else updated_at)',
  `LH_DELETE_FLAG` BOOLEAN COMMENT 'false by default; true when the source deleted the record',
  `LH_DELIVERY_MODE` STRING COMMENT 'Delivery mode of the table: INCREMENTAL (every delivery is incremental; the first is the baseline)',
  `LH_SOURCE_FILE_PATH` STRING COMMENT 'Archive path of the delivery the row came from: archive/<system>/<YYYY>/<MM>/<DD>/<object>.<ext> (same as execution_log.source_file)',
  `LH_LOAD_DATE` DATE COMMENT 'Processing date of the delivery (the YYYY/MM/DD of its archive folder)',
  `LH_LOADED_DTS` TIMESTAMP COMMENT 'Current timestamp when the row was loaded into Stage',
  `PRODUCT_ID` STRING COMMENT 'Business column (as delivered)',
  `SKU` STRING COMMENT 'Business column (as delivered)',
  `PRODUCT_NAME` STRING COMMENT 'Business column (as delivered)',
  `CATEGORY` STRING COMMENT 'Business column (as delivered)',
  `SUBCATEGORY` STRING COMMENT 'Business column (as delivered)',
  `BRAND` STRING COMMENT 'Business column (as delivered)',
  `SUPPLIER_ID` STRING COMMENT 'Business column (as delivered)',
  `UNIT_COST` STRING COMMENT 'Business column (as delivered)',
  `LIST_PRICE` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `LAUNCH_DATE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: products from SAP_S4HANA, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'products', 'retail_insights.source_system' = 'SAP_S4HANA', 'retail_insights.delivery_mode' = 'INCREMENTAL');
