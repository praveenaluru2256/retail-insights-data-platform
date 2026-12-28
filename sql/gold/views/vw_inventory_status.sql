-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_inventory_status
-- Current stock per store and product: status, reorder flag and quantity, value, days since restock, supplier and lead time
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (stock-outs, reorder list for buyers, inventory value)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_inventory_status
COMMENT 'Current stock per store and product: status, reorder flag and quantity, value, days since restock, supplier and lead time'
AS
SELECT i.STORE_ID, s.STORE_NAME, s.REGION, i.PRODUCT_ID, p.PRODUCT_NAME, p.CATEGORY, p.BRAND,
       i.QUANTITY_ON_HAND, i.REORDER_POINT, i.REORDER_QUANTITY, i.STOCK_STATUS, i.REORDER_NEEDED,
       i.UNIT_COST, i.INVENTORY_VALUE, i.LAST_RESTOCK_DATE,
       datediff(current_date(), i.LAST_RESTOCK_DATE)  AS DAYS_SINCE_RESTOCK,
       sup.SUPPLIER_NAME, sup.LEAD_TIME_DAYS,
       CASE WHEN i.REORDER_NEEDED THEN date_add(current_date(), coalesce(sup.LEAD_TIME_DAYS, 0)) END AS EXPECTED_ARRIVAL_IF_ORDERED_TODAY
FROM retail_insights.gold.fact_inventory_snapshot i
JOIN retail_insights.gold.dim_store s ON s.STORE_SK = i.STORE_SK
JOIN retail_insights.gold.dim_product p ON p.PRODUCT_SK = i.PRODUCT_SK
LEFT JOIN retail_insights.gold.dim_supplier sup ON sup.SUPPLIER_ID = p.SUPPLIER_ID
WHERE NOT i.IS_DELETED;
