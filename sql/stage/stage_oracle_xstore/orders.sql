-- =============================================================
-- Stage model DDL: retail_insights.stage_oracle_xstore.orders
-- Used by  : notebooks/stage/models/stage_oracle_xstore/orders.py -> get_increment_stage('orders')
--            (src/retail_insights/macros/stage.py runs this file before every load; IF NOT EXISTS = no-op)
-- Config   : metadata.object_config WHERE object_name = 'orders' (keys, format, delta column, exclusions)
-- Layout   : 11 LH columns first, then 15 business columns (STRING, as delivered, UPPER CASE)
-- Change it: edit this file, then run the model with full_refresh = true (drop + recreate + reload
--            from archive/). New source columns are added automatically at the end (no edit needed).
-- =============================================================

CREATE TABLE IF NOT EXISTS retail_insights.stage_oracle_xstore.orders (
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
  `ORDER_ID` STRING COMMENT 'Business column (as delivered)',
  `CUSTOMER_ID` STRING COMMENT 'Business column (as delivered)',
  `STORE_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_TS` STRING COMMENT 'Business column (as delivered)',
  `CHANNEL` STRING COMMENT 'Business column (as delivered)',
  `ORDER_STATUS` STRING COMMENT 'Business column (as delivered)',
  `PROMOTION_ID` STRING COMMENT 'Business column (as delivered)',
  `SUBTOTAL_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `DISCOUNT_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `TAX_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `TOTAL_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `CURRENCY` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: orders from ORACLE_XSTORE, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'orders', 'retail_insights.source_system' = 'ORACLE_XSTORE', 'retail_insights.delivery_mode' = 'INCREMENTAL');
