-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_return_analysis
-- Returns per month, category and reason: returns, units, refunds, refunds flagged for review, avg days to return
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (return reasons, problem categories, refund review)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_return_analysis
COMMENT 'Returns per month, category and reason: returns, units, refunds, refunds flagged for review, avg days to return'
AS
SELECT d.YEAR_MONTH, p.CATEGORY, p.SUBCATEGORY, r.RETURN_REASON, r.RETURN_STATUS,
       count(*)                                        AS RETURNS,
       sum(r.RETURN_QUANTITY)                          AS UNITS_RETURNED,
       sum(r.REFUND_AMOUNT)                            AS REFUNDS,
       count_if(r.REFUND_EXCEEDS_LINE_TOTAL)           AS REFUNDS_FLAGGED,
       round(avg(r.DAYS_TO_RETURN), 1)                 AS AVG_DAYS_TO_RETURN
FROM retail_insights.gold.fact_returns r
JOIN retail_insights.gold.dim_date d ON d.DATE_KEY = r.DATE_KEY
JOIN retail_insights.gold.dim_product p ON p.PRODUCT_SK = r.PRODUCT_SK
WHERE NOT r.IS_DELETED
GROUP BY ALL;
