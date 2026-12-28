-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_product_performance
-- Per product (current attributes): units, net sales, margin, returns, refund, return rate, sales rank in category
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (product and category performance, best and worst sellers)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_product_performance
COMMENT 'Per product (current attributes): units, net sales, margin, returns, refund, return rate, sales rank in category'
AS
WITH cur AS (SELECT * FROM retail_insights.gold.dim_product WHERE IS_CURRENT AND PRODUCT_SK > 0),
sales AS (
  SELECT p.PRODUCT_ID, sum(f.QUANTITY) AS UNITS_SOLD, sum(f.NET_AMOUNT) AS NET_SALES, sum(f.MARGIN_AMOUNT) AS MARGIN,
         count(DISTINCT f.ORDER_ID) AS ORDERS
  FROM retail_insights.gold.fact_sales f
  JOIN retail_insights.gold.dim_product p ON p.PRODUCT_SK = f.PRODUCT_SK
  WHERE NOT f.IS_DELETED AND NOT f.IS_CANCELLED
  GROUP BY p.PRODUCT_ID
),
rets AS (
  SELECT p.PRODUCT_ID, sum(r.RETURN_QUANTITY) AS UNITS_RETURNED, sum(r.REFUND_AMOUNT) AS REFUNDS
  FROM retail_insights.gold.fact_returns r
  JOIN retail_insights.gold.dim_product p ON p.PRODUCT_SK = r.PRODUCT_SK
  WHERE NOT r.IS_DELETED AND r.RETURN_STATUS <> 'REJECTED'
  GROUP BY p.PRODUCT_ID
)
SELECT c.PRODUCT_ID, c.SKU, c.PRODUCT_NAME, c.CATEGORY, c.SUBCATEGORY, c.BRAND, c.PRICE_BAND, c.LIST_PRICE, c.UNIT_COST,
       c.IS_ACTIVE,
       coalesce(s.ORDERS, 0)                                            AS ORDERS,
       coalesce(s.UNITS_SOLD, 0)                                        AS UNITS_SOLD,
       coalesce(s.NET_SALES, 0)                                         AS NET_SALES,
       coalesce(s.MARGIN, 0)                                            AS MARGIN,
       round(s.MARGIN / nullif(s.NET_SALES, 0) * 100, 2)                AS MARGIN_PCT,
       coalesce(r.UNITS_RETURNED, 0)                                    AS UNITS_RETURNED,
       coalesce(r.REFUNDS, 0)                                           AS REFUNDS,
       round(coalesce(r.UNITS_RETURNED, 0) / nullif(s.UNITS_SOLD, 0) * 100, 2) AS RETURN_RATE_PCT,
       dense_rank() OVER (PARTITION BY c.CATEGORY ORDER BY coalesce(s.NET_SALES, 0) DESC) AS SALES_RANK_IN_CATEGORY
FROM cur c
LEFT JOIN sales s ON s.PRODUCT_ID = c.PRODUCT_ID
LEFT JOIN rets r ON r.PRODUCT_ID = c.PRODUCT_ID;
