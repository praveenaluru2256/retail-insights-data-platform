# 📊 Power BI report

> Design: [semantic model](../docs/semantic-model.md) · [report pages](../docs/power-bi-reports.md)

`retail-insights.pbix` is the Power BI Desktop report on top of the gold layer
(`retail_insights` catalog in Databricks, Import mode), plus four Pipeline Ops pages on the
`retail_insights.metadata` tables.

## Open it in your own Databricks account

1. Open `retail-insights.pbix` in Power BI Desktop.
2. Go to **Transform data > Data source settings** and change the source to your
   workspace: server hostname `<your-workspace>.cloud.databricks.com` and HTTP path
   `/sql/1.0/warehouses/<your-warehouse-id>`.
3. Sign in with **Personal Access Token** when asked. The token is kept by
   Power BI Desktop on your machine; it is never saved in the .pbix file.
4. Click **Refresh**.

## Model

- Facts: Sales, Returns, Payments, Inventory
- Dimensions: Customer, Product, Store, Supplier, Promotion, Date (marked as date table)
- 16 active one-to-many relationships from dimensions to facts
- Ops measures (22) live in their `Ops *` tables; business measures live in the `_Measures` table (24 DAX measures: Net Sales, Orders,
  Gross Margin %, Return Rate, Payment Success Rate, Stock On Hand and more)
- Rows with `IS_DELETED = true` are removed in Power Query; `LH_` lineage columns are dropped

## Report pages

Every page has the same header: a page title, buttons to move between pages,
and four slicers (Year, Month, Region, Channel) that stay in sync across all pages.

| Page | What it shows |
|---|---|
| Executive Summary | Eight KPIs (sales, margin, returns, payments, run success, DQ pass rate), sales and margin trend, region, channel, category, data freshness by layer |
| Sales Overview | KPIs, monthly net sales trend, sales by channel, orders by weekday, gross margin vs 40% target |
| Product Performance | Sales by category and subcategory, top products, units by price band |
| Store and Region | Sales by region, store ranking, store type and size |
| Customer Insights | Sales by state, top customers, gender split, monthly sales vs customers |
| Promotions | Sales, orders and discounts by promotion type, promotion results table |
| Returns | Returns by reason and status, most returned products, cumulative refunds |
| Payments | Payments by method and status, success rate vs 98% target |
| Inventory | Inventory value by category and region, stock by store and status |

## Pipeline Ops pages (metadata tracking)

The four ops pages have their own navigation bar and their own slicers (not synced with the business pages).
They read seven `Ops *` queries on `retail_insights.metadata`, with timestamps converted to CST.

| Page | What it shows |
|---|---|
| Pipeline Health | Run count, success %, failures, average duration, rows inserted, last run; runs by layer and status; daily runs vs failures; latest object runs |
| Data Quality Scorecard | DQ checks, pass %, failed ERROR and WARN rules; pass % by layer and day; checks by rule group; failed checks to review |
| Watermarks & Freshness | Objects tracked, objects with failures, hours since last success, batches allocated; watermark (epoch ms / commit version / batch id) and last success per object |
| Errors & Quarantine | Errors by type and severity, daily errors, error details; quarantined silver records by object and status |

Details: [Pipeline Ops pages](../docs/power-bi-reports.md#6-pipeline-ops-pages-metadata-tracking).

## Notes

- Promotion type charts leave out orders with no promotion; those are shown in the
  Promotion Results table as "No promotion" and in the Promo Sales % KPI.
- "Unknown" product rows come from facts that link to the unknown (-1) product member.
- Payments (all statuses) includes completed, pending and refunded payments, so it is
  higher than Net Sales.
- Items To Reorder uses the latest inventory snapshot only.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
