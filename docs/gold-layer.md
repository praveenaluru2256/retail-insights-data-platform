# 🟡 Gold layer

> **Purpose:** the star schema Power BI reads – 6 dimensions, 4 facts, 8 KPI views – loaded incrementally from silver
> with point-in-time dimension keys. Previous: [silver](silver-layer.md) · Next: [semantic model](semantic-model.md)

```mermaid
flowchart LR
    S[("⚪ silver tables")] -- "LH_BATCH_ID &gt; watermark" --> BS["BUILD_SQL<br/>per notebook"]
    BS --> DIM["6 dim_*<br/>SCD2 versions keep silver LH_SK<br/>unknown member -1"]
    BS --> FCT["4 fact_*<br/>point-in-time join:<br/>event time in [EFFECTIVE_FROM, EFFECTIVE_TO)"]
    DIM --> FCT
    DIM & FCT --> VW["8 vw_* KPI views"]
    DIM & FCT --> PBI["📊 Power BI<br/>semantic model"]
    classDef bi fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    class S silver
    class BS,DIM,FCT,VW gold
    class PBI bi
```

| At a glance | |
|---|---|
| Schema | `retail_insights.gold` |
| Load | MERGE on the key with `LH_ROW_HASH` change detection; facts linked to `-1` rebuilt every run until the dimension arrives |
| Watermark | highest silver `LH_BATCH_ID` read – `object_state` layer GOLD |
| Function | `get_increment_gold` (`src/retail_insights/macros/gold.py`) |
| Job | `gold_load` every hour at :00 – see [lakeflow-jobs.md](lakeflow-jobs.md) |

---

Gold is the **star schema for Power BI**: dimensions and facts as Delta tables in `retail_insights.gold`, loaded
incrementally from silver, and KPI views on top.

```
silver_<system>.<table>  ──(LH_BATCH_ID > watermark)──►  gold.dim_*   (SCD2 versions keep their silver LH_SK)
                                                          gold.fact_*  (point-in-time join to the dimensions)
                                                          gold.vw_*    KPI views (no load, always current)
```

## Tables

| Table | Grain / key | Built from | Notes |
|---|---|---|---|
| dim_date | DATE_KEY (yyyyMMdd) | generated | 2020-01-01 – 2030-12-31, -1 = unknown |
| dim_customer | CUSTOMER_SK | silver_salesforce.customers | SCD2: one row per version |
| dim_product | PRODUCT_SK | silver_sap_s4hana.products | SCD2: price / category history |
| dim_store | STORE_SK | silver_workday.stores | SCD2: manager / region history |
| dim_supplier | SUPPLIER_SK | silver_sap_ariba.suppliers | SCD1 |
| dim_promotion | PROMOTION_SK | silver_salesforce_mc.promotions | SCD1, 0 = no promotion |
| fact_sales | ORDER_ITEM_ID | order_items + orders | net sales, discount, cost (product cost at order time), margin |
| fact_payments | PAYMENT_ID | payments + orders | method, status, amount |
| fact_returns | RETURN_ID | returns + orders | reason, refund, days to return |
| fact_inventory_snapshot | STORE_ID + PRODUCT_ID | inventory | stock status, reorder flag, inventory value |

Every dimension has an **unknown member** `-1`. Facts pick the dimension **version that was valid when the event
happened** (`event time >= EFFECTIVE_FROM AND < EFFECTIVE_TO`): a sale keeps the customer's address and the product's
cost of that day, even after they change.

Columns: business columns first (for Power BI), then 5 LH columns:
`LH_SOURCE_BATCH_ID`, `LH_ROW_HASH`, `LH_BATCH_ID`, `LH_CREATED_DTS`, `LH_UPDATED_DTS`.

## Load (`get_increment_gold`, `BUILD_SQL` in each notebook)

1. `BUILD_SQL` with `{watermark}` = `object_state.watermark` (layer GOLD): the silver rows with `LH_BATCH_ID` above it.
   Silver batch ids are global, so one watermark covers facts built from two silver tables.
2. MERGE on the key: new → INSERT, `LH_ROW_HASH` changed → UPDATE.
3. Watermark = the highest silver batch read – only after success.

**Self-healing:** a failed run moves nothing, so the next run builds the same rows again (MERGE is idempotent); and
facts that point to an unknown member (-1) are rebuilt by **every** run until the dimension has the key
(late-arriving dimensions).

## KPI views (`sql/gold/views/`)

| View | Answers |
|---|---|
| vw_daily_sales | sales per day, store, region and channel: orders, units, gross / net sales, discounts, margin %, AOV |
| vw_monthly_kpis | one row per month: net sales, orders, active customers, AOV, margin %, returns, return rate, month-over-month growth |
| vw_product_performance | per product: units, net sales, margin, returns, return rate, rank in category |
| vw_customer_rfm | per customer: lifetime value, frequency, recency, RFM scores and segment (Champions, Loyal, At risk ...) |
| vw_return_analysis | returns per month, category and reason; refunds flagged for review |
| vw_promotion_effectiveness | per promotion vs no promotion: orders, net sales, discount given, AOV, share of sales |
| vw_inventory_status | current stock: status, reorder flag, value, days since restock, supplier lead time |
| vw_payment_summary | per month and method: payments, success rate, refunds, pending |

Deleted rows and cancelled orders are left out of the KPIs.

## Data quality (`tests/validation/gold_checks.py`)

Per table in `metadata.dq_rules` (`gold.<table>.<check>`): key filled and unique, SCD columns consistent
(dimensions), dimension keys filled and amounts sane (facts), `no_unknown_members` (WARN), and `row_count_match`
(the table has exactly the rows its silver source says).

## Job `gold_load` (`jobs/gold_load.yml`)

Dimensions first, then facts (see the job file for the graph), serverless performance optimized, hourly schedule
at :00 America/Chicago, loading the silver of the hour before (`silver_load` runs at :40).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
