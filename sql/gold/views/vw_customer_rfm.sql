-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_customer_rfm
-- Per customer: first / last order, frequency, monetary value (lifetime value), recency, RFM scores 1-5 and segment
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (customer segmentation, lifetime value, churn risk)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_customer_rfm
COMMENT 'Per customer: first / last order, frequency, monetary value (lifetime value), recency, RFM scores 1-5 and segment'
AS
WITH cur AS (SELECT * FROM retail_insights.gold.dim_customer WHERE IS_CURRENT AND CUSTOMER_SK > 0),
orders AS (
  SELECT c.CUSTOMER_ID, f.ORDER_ID, min(to_date(f.ORDER_TS)) AS ORDER_DATE, sum(f.NET_AMOUNT) AS ORDER_VALUE
  FROM retail_insights.gold.fact_sales f
  JOIN retail_insights.gold.dim_customer c ON c.CUSTOMER_SK = f.CUSTOMER_SK
  WHERE NOT f.IS_DELETED AND NOT f.IS_CANCELLED
  GROUP BY c.CUSTOMER_ID, f.ORDER_ID
),
rfm AS (
  SELECT CUSTOMER_ID, min(ORDER_DATE) AS FIRST_ORDER_DATE, max(ORDER_DATE) AS LAST_ORDER_DATE,
         count(*) AS FREQUENCY, sum(ORDER_VALUE) AS MONETARY, datediff(current_date(), max(ORDER_DATE)) AS RECENCY_DAYS
  FROM orders GROUP BY CUSTOMER_ID
),
scored AS (
  SELECT *, ntile(5) OVER (ORDER BY RECENCY_DAYS DESC) AS R_SCORE,
            ntile(5) OVER (ORDER BY FREQUENCY) AS F_SCORE,
            ntile(5) OVER (ORDER BY MONETARY) AS M_SCORE
  FROM rfm
)
SELECT c.CUSTOMER_ID, c.FULL_NAME, c.EMAIL, c.CITY, c.STATE, c.GENDER, c.SIGNUP_DATE, c.IS_ACTIVE,
       s.FIRST_ORDER_DATE, s.LAST_ORDER_DATE, s.RECENCY_DAYS, s.FREQUENCY,
       s.MONETARY                                              AS LIFETIME_VALUE,
       round(s.MONETARY / nullif(s.FREQUENCY, 0), 2)           AS AVG_ORDER_VALUE,
       s.R_SCORE, s.F_SCORE, s.M_SCORE,
       concat(s.R_SCORE, s.F_SCORE, s.M_SCORE)                 AS RFM_CODE,
       CASE WHEN s.R_SCORE IS NULL THEN 'No orders'
            WHEN s.R_SCORE >= 4 AND s.F_SCORE >= 4 THEN 'Champions'
            WHEN s.R_SCORE >= 3 AND s.F_SCORE >= 3 THEN 'Loyal'
            WHEN s.R_SCORE >= 4 AND s.F_SCORE <= 2 THEN 'New / Promising'
            WHEN s.R_SCORE <= 2 AND s.F_SCORE >= 3 THEN 'At risk'
            WHEN s.R_SCORE <= 2 AND s.F_SCORE <= 2 THEN 'Hibernating'
            ELSE 'Needs attention' END                         AS SEGMENT
FROM cur c
LEFT JOIN scored s ON s.CUSTOMER_ID = c.CUSTOMER_ID;
