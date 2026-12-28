-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_daily_sales
-- Sales per day, store and channel: orders, units, gross / net sales, discount, cost, margin, AOV
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (daily sales trend, store and region comparison)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_daily_sales
COMMENT 'Sales per day, store and channel: orders, units, gross / net sales, discount, cost, margin, AOV'
AS
WITH sales AS (
  SELECT f.*, d.DATE, d.YEAR, d.MONTH, d.YEAR_MONTH, d.DAY_NAME, d.IS_WEEKEND
  FROM retail_insights.gold.fact_sales f
  JOIN retail_insights.gold.dim_date d ON d.DATE_KEY = f.DATE_KEY
  WHERE NOT f.IS_DELETED AND NOT f.IS_CANCELLED
)
SELECT s.DATE, s.YEAR, s.MONTH, s.YEAR_MONTH, s.DAY_NAME, s.IS_WEEKEND,
       st.STORE_ID, st.STORE_NAME, st.STORE_TYPE, st.REGION, st.STATE, s.CHANNEL,
       count(DISTINCT s.ORDER_ID)                                         AS ORDERS,
       sum(s.QUANTITY)                                                    AS UNITS,
       sum(s.GROSS_AMOUNT)                                                AS GROSS_SALES,
       sum(s.DISCOUNT_AMOUNT)                                             AS DISCOUNTS,
       sum(s.NET_AMOUNT)                                                  AS NET_SALES,
       sum(s.COST_AMOUNT)                                                 AS COST,
       sum(s.MARGIN_AMOUNT)                                               AS MARGIN,
       round(sum(s.MARGIN_AMOUNT) / nullif(sum(s.NET_AMOUNT), 0) * 100, 2) AS MARGIN_PCT,
       round(sum(s.NET_AMOUNT) / nullif(count(DISTINCT s.ORDER_ID), 0), 2) AS AVG_ORDER_VALUE
FROM sales s
JOIN retail_insights.gold.dim_store st ON st.STORE_SK = s.STORE_SK
GROUP BY ALL;
