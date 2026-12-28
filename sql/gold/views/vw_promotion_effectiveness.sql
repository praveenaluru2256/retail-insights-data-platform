-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_promotion_effectiveness
-- Per promotion (and no promotion): orders, units, net sales, discount given, AOV, margin %, share of net sales
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (promotion ROI and comparison with full-price orders)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_promotion_effectiveness
COMMENT 'Per promotion (and no promotion): orders, units, net sales, discount given, AOV, margin %, share of net sales'
AS
WITH sales AS (
  SELECT f.PROMOTION_SK, count(DISTINCT f.ORDER_ID) AS ORDERS, sum(f.QUANTITY) AS UNITS, sum(f.NET_AMOUNT) AS NET_SALES,
         sum(f.DISCOUNT_AMOUNT) AS LINE_DISCOUNTS, sum(f.MARGIN_AMOUNT) AS MARGIN
  FROM retail_insights.gold.fact_sales f
  WHERE NOT f.IS_DELETED AND NOT f.IS_CANCELLED
  GROUP BY f.PROMOTION_SK
)
SELECT p.PROMOTION_ID, p.PROMOTION_NAME, p.PROMOTION_TYPE, p.DISCOUNT_PCT, p.APPLIES_TO_CATEGORY, p.START_DATE,
       p.END_DATE, p.DURATION_DAYS,
       coalesce(s.ORDERS, 0)                                        AS ORDERS,
       coalesce(s.UNITS, 0)                                         AS UNITS,
       coalesce(s.NET_SALES, 0)                                     AS NET_SALES,
       coalesce(s.LINE_DISCOUNTS, 0)                                AS DISCOUNT_GIVEN,
       round(s.NET_SALES / nullif(s.ORDERS, 0), 2)                  AS AVG_ORDER_VALUE,
       round(s.MARGIN / nullif(s.NET_SALES, 0) * 100, 2)            AS MARGIN_PCT,
       round(s.NET_SALES / nullif(sum(s.NET_SALES) OVER (), 0) * 100, 2) AS SHARE_OF_NET_SALES_PCT
FROM retail_insights.gold.dim_promotion p
LEFT JOIN sales s ON s.PROMOTION_SK = p.PROMOTION_SK
WHERE p.PROMOTION_SK >= 0;
