-- Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
-- =============================================================
-- Gold KPI view: retail_insights.gold.vw_payment_summary
-- Payments per month and method: payments, amount, success rate, refunds
-- Run      : in the Databricks SQL Editor (CREATE OR REPLACE: run again after changing it). A view has no load:
--            it always shows the current gold tables (deleted rows and cancelled orders left out).
-- Used by  : Power BI (payment mix and failed / refunded payments)
-- =============================================================

CREATE OR REPLACE VIEW retail_insights.gold.vw_payment_summary
COMMENT 'Payments per month and method: payments, amount, success rate, refunds'
AS
SELECT d.YEAR_MONTH, f.PAYMENT_METHOD,
       count(*)                                                 AS PAYMENTS,
       sum(f.AMOUNT)                                            AS AMOUNT,
       count_if(f.IS_SUCCESSFUL)                                AS SUCCESSFUL_PAYMENTS,
       round(count_if(f.IS_SUCCESSFUL) / count(*) * 100, 2)     AS SUCCESS_RATE_PCT,
       count_if(f.IS_REFUNDED)                                  AS REFUNDED_PAYMENTS,
       sum(CASE WHEN f.IS_REFUNDED THEN f.AMOUNT ELSE 0 END)    AS REFUNDED_AMOUNT,
       count_if(f.PAYMENT_STATUS = 'PENDING')                   AS PENDING_PAYMENTS
FROM retail_insights.gold.fact_payments f
JOIN retail_insights.gold.dim_date d ON d.DATE_KEY = f.DATE_KEY
WHERE NOT f.IS_DELETED
GROUP BY ALL;
