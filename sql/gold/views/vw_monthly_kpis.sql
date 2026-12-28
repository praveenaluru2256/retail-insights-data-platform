-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_monthly_kpis
-- One row per month: net sales, orders, active customers, AOV, margin %, returns, refund and return rate
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (executive KPI cards and month-over-month trend)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_monthly_kpis
COMMENT 'One row per month: net sales, orders, active customers, AOV, margin %, returns, refund and return rate'
AS
WITH sales AS (
  SELECT d.YEAR_MONTH,
         sum(f.NET_AMOUNT)                    AS NET_SALES,
         sum(f.MARGIN_AMOUNT)                 AS MARGIN,
         sum(f.QUANTITY)                      AS UNITS_SOLD,
         count(DISTINCT f.ORDER_ID)           AS ORDERS,
         count(DISTINCT c.CUSTOMER_ID)        AS ACTIVE_CUSTOMERS
  FROM retail_insights.gold.fact_sales f
  JOIN retail_insights.gold.dim_date d ON d.DATE_KEY = f.DATE_KEY
  JOIN retail_insights.gold.dim_customer c ON c.CUSTOMER_SK = f.CUSTOMER_SK
  WHERE NOT f.IS_DELETED AND NOT f.IS_CANCELLED
  GROUP BY d.YEAR_MONTH
),
rets AS (
  SELECT d.YEAR_MONTH, count(*) AS RETURNS, sum(r.RETURN_QUANTITY) AS UNITS_RETURNED, sum(r.REFUND_AMOUNT) AS REFUNDS
  FROM retail_insights.gold.fact_returns r
  JOIN retail_insights.gold.dim_date d ON d.DATE_KEY = r.DATE_KEY
  WHERE NOT r.IS_DELETED AND r.RETURN_STATUS <> 'REJECTED'
  GROUP BY d.YEAR_MONTH
)
SELECT s.YEAR_MONTH, s.NET_SALES, s.MARGIN,
       round(s.MARGIN / nullif(s.NET_SALES, 0) * 100, 2)              AS MARGIN_PCT,
       s.ORDERS, s.ACTIVE_CUSTOMERS, s.UNITS_SOLD,
       round(s.NET_SALES / nullif(s.ORDERS, 0), 2)                    AS AVG_ORDER_VALUE,
       coalesce(r.RETURNS, 0)                                         AS RETURNS,
       coalesce(r.UNITS_RETURNED, 0)                                  AS UNITS_RETURNED,
       coalesce(r.REFUNDS, 0)                                         AS REFUNDS,
       round(coalesce(r.UNITS_RETURNED, 0) / nullif(s.UNITS_SOLD, 0) * 100, 2) AS RETURN_RATE_PCT,
       round((s.NET_SALES - lag(s.NET_SALES) OVER (ORDER BY s.YEAR_MONTH))
             / nullif(lag(s.NET_SALES) OVER (ORDER BY s.YEAR_MONTH), 0) * 100, 2) AS NET_SALES_MOM_PCT
FROM sales s
LEFT JOIN rets r ON r.YEAR_MONTH = s.YEAR_MONTH;
