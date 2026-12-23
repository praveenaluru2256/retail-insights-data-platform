-- =============================================================
-- 01_create_stage_tables.sql
-- Purpose : Stage tables - one per object in stage_<system_of_record>
-- Where   : Databricks SQL Editor, after sql/setup/01 and sql/metadata/01..02
-- Safe to re-run: yes (IF NOT EXISTS)
-- Keep in step with object_config when the stage layout changes.
--   notebooks/stage/get_increment_stage.py creates the same tables from object_config and the
--   landing files, and rebuilds a table whose layout changed (stage is reloadable).
--
-- Layout of every table:
--   LH_ROW_ID, LH_BATCH_ID, LH_SOURCE_ROW_NUM, LH_SOURCE_SYSTEM, LH_SOURCE_FILE_NAME,
--   LH_SRC_CHANGE_DTS, LH_DELETE_FLAG, LH_DELIVERY_MODE, LH_SOURCE_FILE_PATH, LH_LOAD_DATE,
--   LH_LOADED_DTS   (LH columns, always first; all column names UPPER CASE)
--   <business columns as delivered, STRING, source order>
--   column standard: updated_at -> LASTMODIFIEDDATE; SYSTEMMODIFIEDDATE (cdc_ts, else updated_at)
--   right before it; cdc_op / cdc_ts removed (-> LH_DELETE_FLAG / LH_SRC_CHANGE_DTS);
--   object_config.excluded_columns never loaded (customers: loyalty_tier)
-- =============================================================

-- ---------- retail_insights.stage_sap_ariba ----------
CREATE TABLE IF NOT EXISTS retail_insights.stage_sap_ariba.suppliers (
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
  `SUPPLIER_ID` STRING COMMENT 'Business column (as delivered)',
  `SUPPLIER_NAME` STRING COMMENT 'Business column (as delivered)',
  `CONTACT_EMAIL` STRING COMMENT 'Business column (as delivered)',
  `PHONE` STRING COMMENT 'Business column (as delivered)',
  `COUNTRY` STRING COMMENT 'Business column (as delivered)',
  `CITY` STRING COMMENT 'Business column (as delivered)',
  `LEAD_TIME_DAYS` STRING COMMENT 'Business column (as delivered)',
  `RATING` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: suppliers from SAP_ARIBA, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'suppliers', 'retail_insights.source_system' = 'SAP_ARIBA', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- retail_insights.stage_workday ----------
CREATE TABLE IF NOT EXISTS retail_insights.stage_workday.stores (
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
  `STORE_ID` STRING COMMENT 'Business column (as delivered)',
  `STORE_NAME` STRING COMMENT 'Business column (as delivered)',
  `STORE_TYPE` STRING COMMENT 'Business column (as delivered)',
  `CITY` STRING COMMENT 'Business column (as delivered)',
  `STATE` STRING COMMENT 'Business column (as delivered)',
  `ZIP_CODE` STRING COMMENT 'Business column (as delivered)',
  `REGION` STRING COMMENT 'Business column (as delivered)',
  `MANAGER_NAME` STRING COMMENT 'Business column (as delivered)',
  `OPENED_DATE` STRING COMMENT 'Business column (as delivered)',
  `SQUARE_FEET` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: stores from WORKDAY, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'stores', 'retail_insights.source_system' = 'WORKDAY', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- retail_insights.stage_salesforce_mc ----------
CREATE TABLE IF NOT EXISTS retail_insights.stage_salesforce_mc.promotions (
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
  `PROMOTION_ID` STRING COMMENT 'Business column (as delivered)',
  `PROMOTION_NAME` STRING COMMENT 'Business column (as delivered)',
  `PROMOTION_TYPE` STRING COMMENT 'Business column (as delivered)',
  `DISCOUNT_PCT` STRING COMMENT 'Business column (as delivered)',
  `APPLIES_TO_CATEGORY` STRING COMMENT 'Business column (as delivered)',
  `START_DATE` STRING COMMENT 'Business column (as delivered)',
  `END_DATE` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: promotions from SALESFORCE_MC, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'promotions', 'retail_insights.source_system' = 'SALESFORCE_MC', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- retail_insights.stage_sap_s4hana ----------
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

-- ---------- retail_insights.stage_salesforce ----------
CREATE TABLE IF NOT EXISTS retail_insights.stage_salesforce.customers (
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
  `CUSTOMER_ID` STRING COMMENT 'Business column (as delivered)',
  `FIRST_NAME` STRING COMMENT 'Business column (as delivered)',
  `LAST_NAME` STRING COMMENT 'Business column (as delivered)',
  `EMAIL` STRING COMMENT 'Business column (as delivered)',
  `PHONE` STRING COMMENT 'Business column (as delivered)',
  `GENDER` STRING COMMENT 'Business column (as delivered)',
  `DATE_OF_BIRTH` STRING COMMENT 'Business column (as delivered)',
  `ADDRESS_LINE` STRING COMMENT 'Business column (as delivered)',
  `CITY` STRING COMMENT 'Business column (as delivered)',
  `STATE` STRING COMMENT 'Business column (as delivered)',
  `ZIP_CODE` STRING COMMENT 'Business column (as delivered)',
  `SIGNUP_DATE` STRING COMMENT 'Business column (as delivered)',
  `IS_ACTIVE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: customers from SALESFORCE, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'customers', 'retail_insights.source_system' = 'SALESFORCE', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- retail_insights.stage_oracle_xstore ----------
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

CREATE TABLE IF NOT EXISTS retail_insights.stage_oracle_xstore.order_items (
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
  `ORDER_ITEM_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_ID` STRING COMMENT 'Business column (as delivered)',
  `LINE_NUMBER` STRING COMMENT 'Business column (as delivered)',
  `PRODUCT_ID` STRING COMMENT 'Business column (as delivered)',
  `QUANTITY` STRING COMMENT 'Business column (as delivered)',
  `UNIT_PRICE` STRING COMMENT 'Business column (as delivered)',
  `DISCOUNT_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `LINE_TOTAL` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: order_items from ORACLE_XSTORE, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'order_items', 'retail_insights.source_system' = 'ORACLE_XSTORE', 'retail_insights.delivery_mode' = 'INCREMENTAL');

CREATE TABLE IF NOT EXISTS retail_insights.stage_oracle_xstore.returns (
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
  `RETURN_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_ITEM_ID` STRING COMMENT 'Business column (as delivered)',
  `PRODUCT_ID` STRING COMMENT 'Business column (as delivered)',
  `CUSTOMER_ID` STRING COMMENT 'Business column (as delivered)',
  `RETURN_TS` STRING COMMENT 'Business column (as delivered)',
  `RETURN_REASON` STRING COMMENT 'Business column (as delivered)',
  `RETURN_QUANTITY` STRING COMMENT 'Business column (as delivered)',
  `REFUND_AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `RETURN_STATUS` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: returns from ORACLE_XSTORE, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'returns', 'retail_insights.source_system' = 'ORACLE_XSTORE', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- retail_insights.stage_adyen ----------
CREATE TABLE IF NOT EXISTS retail_insights.stage_adyen.payments (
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
  `PAYMENT_ID` STRING COMMENT 'Business column (as delivered)',
  `ORDER_ID` STRING COMMENT 'Business column (as delivered)',
  `PAYMENT_TS` STRING COMMENT 'Business column (as delivered)',
  `PAYMENT_METHOD` STRING COMMENT 'Business column (as delivered)',
  `PAYMENT_STATUS` STRING COMMENT 'Business column (as delivered)',
  `AMOUNT` STRING COMMENT 'Business column (as delivered)',
  `CURRENCY` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: payments from ADYEN, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'payments', 'retail_insights.source_system' = 'ADYEN', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- retail_insights.stage_manhattan_wms ----------
CREATE TABLE IF NOT EXISTS retail_insights.stage_manhattan_wms.inventory (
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
  `STORE_ID` STRING COMMENT 'Business column (as delivered)',
  `PRODUCT_ID` STRING COMMENT 'Business column (as delivered)',
  `QUANTITY_ON_HAND` STRING COMMENT 'Business column (as delivered)',
  `REORDER_POINT` STRING COMMENT 'Business column (as delivered)',
  `REORDER_QUANTITY` STRING COMMENT 'Business column (as delivered)',
  `LAST_RESTOCK_DATE` STRING COMMENT 'Business column (as delivered)',
  `SNAPSHOT_DATE` STRING COMMENT 'Business column (as delivered)',
  `CREATED_AT` STRING COMMENT 'Business column (as delivered)',
  `SYSTEMMODIFIEDDATE` STRING COMMENT 'When the source system last modified the record (source cdc_ts, else updated_at)',
  `LASTMODIFIEDDATE` STRING COMMENT 'When the record was last modified in the source (source column updated_at)'
)
COMMENT 'Stage: inventory from MANHATTAN_WMS, INCREMENTAL (LH columns + business columns as delivered)'
TBLPROPERTIES ('retail_insights.layer' = 'stage', 'retail_insights.source_object' = 'inventory', 'retail_insights.source_system' = 'MANHATTAN_WMS', 'retail_insights.delivery_mode' = 'INCREMENTAL');

-- ---------- Validation ----------
-- Expected: 10 tables in 8 stage_* schemas; each has 11 LH_ columns at positions 0-10
SELECT table_schema, table_name,
       count_if(startswith(lower(column_name), 'lh_'))     AS lh_columns,
       count_if(NOT startswith(lower(column_name), 'lh_')) AS business_columns
FROM retail_insights.information_schema.columns
WHERE table_schema LIKE 'stage\\_%'
GROUP BY ALL ORDER BY ALL;
