# 🧮 Semantic model (Power BI)

> The Power BI semantic model in [`powerbi/retail-insights.pbix`](../powerbi) sits on the **gold star schema**. It is
> built the way an analyst team builds one: clean tables in Power Query, a star of single-direction relationships,
> a marked date table, hidden keys, and all business logic in one measures table.

---

## 1. Views vs semantic model vs report

| Piece | Lives in | Holds | Built by |
|---|---|---|---|
| **Gold tables** (`dim_*`, `fact_*`) | Databricks | Clean, conformed, incremental data | `gold_load` |
| **KPI views** (`vw_*`) | Databricks | Pre-aggregated answers for SQL users | DDL in `sql/gold/views/` |
| **Semantic model** | `.pbix` (Power BI) | Tables, relationships, hierarchies, formats, **DAX measures** | Power BI Desktop |
| **Report** | `.pbix` (Power BI) | Pages and visuals that use the model | Power BI Desktop – see [power-bi-reports.md](power-bi-reports.md) |

The report reads the **gold tables**, not the views: measures aggregate at any grain the slicers ask for, which a
pre-aggregated view cannot do.

---

## 2. Connection

```mermaid
flowchart LR
    G[("🟡 Databricks<br/>retail_insights.gold")] -- "Azure Databricks / Databricks connector<br/>SQL warehouse HTTP path" --> PQ["⚙️ Power Query<br/>clean · rename · filter"]
    PQ -- "Import mode" --> M["🧮 Semantic model<br/>relationships · measures"]
    M --> R["📊 Report<br/>8 pages"]

    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef pq fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef model fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bi fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    class G gold
    class PQ pq
    class M model
    class R bi
```

| Setting | Value |
|---|---|
| Connector | Databricks (`DatabricksMultiCloud.Catalogs`) |
| Server | `<workspace>.cloud.databricks.com` |
| HTTP path | `/sql/1.0/warehouses/<warehouse-id>` (Serverless Starter Warehouse) |
| Mode | **Import** – fast visuals, refresh after `gold_load` |
| Authentication | Personal access token, kept by Power BI Desktop (never in the file or Git) |

---

## 3. Power Query rules (every table)

| Rule | Why |
|---|---|
| Remove every `LH_*` column | Lineage columns are for engineers, not report users |
| Facts: keep `IS_DELETED <> true`, then drop `IS_DELETED` | Soft-deleted rows never reach a KPI |
| `Table.StopFolding` before the `IS_DELETED` filter | The connector folds booleans to `0/1`, which Spark SQL rejects |
| Date: replace the unknown row (`DATE_KEY = -1`) with first date − 1 day, `MONTH` / `DAY_OF_WEEK` 0 | A marked date table must have unique, non-blank dates |
| Supplier: keep `IS_CURRENT = true`, distinct on `SUPPLIER_ID` | Products link to suppliers by business id |
| Friendly table names | `fact_sales` → **Sales**, `dim_customer` → **Customer**, … |

---

## 4. Star schema

```mermaid
erDiagram
    Date ||--o{ Sales : "DATE_KEY"
    Date ||--o{ Payments : "DATE_KEY"
    Date ||--o{ Returns : "DATE_KEY"
    Date ||--o{ Inventory : "DATE_KEY"
    Customer ||--o{ Sales : "CUSTOMER_SK"
    Customer ||--o{ Payments : "CUSTOMER_SK"
    Customer ||--o{ Returns : "CUSTOMER_SK"
    Product ||--o{ Sales : "PRODUCT_SK"
    Product ||--o{ Returns : "PRODUCT_SK"
    Product ||--o{ Inventory : "PRODUCT_SK"
    Store ||--o{ Sales : "STORE_SK"
    Store ||--o{ Payments : "STORE_SK"
    Store ||--o{ Returns : "STORE_SK"
    Store ||--o{ Inventory : "STORE_SK"
    Promotion ||--o{ Sales : "PROMOTION_SK"
    Supplier ||--o{ Product : "SUPPLIER_ID"

    Sales {
        string ORDER_ITEM_ID PK
        int DATE_KEY FK
        bigint CUSTOMER_SK FK
        bigint PRODUCT_SK FK
        bigint STORE_SK FK
        bigint PROMOTION_SK FK
        string CHANNEL
        int QUANTITY
        decimal NET_AMOUNT
        decimal DISCOUNT_AMOUNT
        decimal MARGIN_AMOUNT
    }
    Payments {
        string PAYMENT_ID PK
        int DATE_KEY FK
        bigint CUSTOMER_SK FK
        bigint STORE_SK FK
        string PAYMENT_METHOD
        string PAYMENT_STATUS
        decimal AMOUNT
    }
    Returns {
        string RETURN_ID PK
        int DATE_KEY FK
        bigint CUSTOMER_SK FK
        bigint PRODUCT_SK FK
        bigint STORE_SK FK
        string RETURN_REASON
        int RETURN_QUANTITY
        decimal REFUND_AMOUNT
    }
    Inventory {
        string STORE_ID PK
        string PRODUCT_ID PK
        int DATE_KEY FK
        bigint STORE_SK FK
        bigint PRODUCT_SK FK
        int QUANTITY_ON_HAND
        string STOCK_STATUS
        decimal INVENTORY_VALUE
    }
    Customer {
        bigint CUSTOMER_SK PK
        string CUSTOMER_ID
        string FULL_NAME
        string GENDER
        string CITY
        string STATE
    }
    Product {
        bigint PRODUCT_SK PK
        string PRODUCT_ID
        string PRODUCT_NAME
        string CATEGORY
        string SUBCATEGORY
        string PRICE_BAND
        string SUPPLIER_ID FK
    }
    Store {
        bigint STORE_SK PK
        string STORE_NAME
        string STORE_TYPE
        string REGION
        string STORE_SIZE_BAND
    }
    Promotion {
        bigint PROMOTION_SK PK
        string PROMOTION_NAME
        string PROMOTION_TYPE
        decimal DISCOUNT_PCT
    }
    Supplier {
        string SUPPLIER_ID PK
        string SUPPLIER_NAME
        string COUNTRY
        int LEAD_TIME_DAYS
    }
    Date {
        int DATE_KEY PK
        date DATE
        int YEAR
        int QUARTER
        string MONTH_NAME
        string YEAR_MONTH
        string DAY_NAME
    }
```

| Rule | Setting |
|---|---|
| Relationships | **16 active**, many-to-one, single direction (dimension filters fact) |
| Fact-to-fact | None – the 3 auto-detected fact-to-fact links were deleted |
| SCD2 dimensions | Facts hold the **version key** valid at event time (`CUSTOMER_SK`, `PRODUCT_SK`, `STORE_SK`), so history is correct without extra filters |
| Unknown members | `-1` rows exist in every dimension, so no fact row is lost; they show as **Unknown** |

---

## 5. Model settings

| Item | Setting |
|---|---|
| Date table | **Date** marked as date table on `DATE` |
| Sort by column | `MONTH_NAME` by `MONTH`, `DAY_NAME` by `DAY_OF_WEEK` |
| Hierarchy | **Calendar**: Year → Quarter → Month → Date |
| Hidden | every `_SK` key and `DATE_KEY` (users pick attributes, not keys) |
| Data categories | Customer / Store: `CITY` = City, `STATE` = State or Province, `ZIP_CODE` = Postal code |
| Measures table | `_Measures` (`ROW("Placeholder", BLANK())`, placeholder hidden) |
| Refresh time | `Refresh Info` = `ROW("Last Refresh UTC", UTCNOW())` – a calculated table, so it is re-evaluated on every refresh; measure **Last Refresh (CST)** = `"Last refresh: " & FORMAT(MAX('Refresh Info'[Last Refresh UTC]) - 6/24, "mm/dd/yyyy hh:mm AM/PM") & " CST"` |

---

## 6. Measures (24, table `_Measures`)

| Area | Measure | Meaning | Format |
|---|---|---|---|
| 💰 Sales | Net Sales | Sum of `NET_AMOUNT` | Currency |
| | Gross Sales | Sum of `GROSS_AMOUNT` | Currency |
| | Discount Amount | Sum of `DISCOUNT_AMOUNT` | Currency |
| | Gross Margin | Sum of `MARGIN_AMOUNT` | Currency |
| | Gross Margin % | Gross Margin ÷ Net Sales | % |
| | Orders | Distinct `ORDER_ID` | Whole number |
| | Cancelled Orders | Distinct orders with `IS_CANCELLED` | Whole number |
| | Units Sold | Sum of `QUANTITY` | Whole number |
| | Average Order Value | Net Sales ÷ Orders | Currency |
| | Customers | Distinct customers with a sale | Whole number |
| 📅 Time | Net Sales MTD | Month to date | Currency |
| | Net Sales LY | Same period last year | Currency |
| | Net Sales Prior Month | Previous month | Currency |
| | MoM Growth % | (Net Sales − Prior Month) ÷ Prior Month | % |
| 🏷️ Promotions | Promo Sales % | Net Sales where `PROMOTION_SK > 0` ÷ Net Sales | % |
| ↩️ Returns | Returned Units | Sum of `RETURN_QUANTITY` | Whole number |
| | Refund Amount | Sum of `REFUND_AMOUNT` | Currency |
| | Return Rate | Returned Units ÷ Units Sold | % |
| 💳 Payments | Payment Amount | Sum of `AMOUNT` (all statuses) | Currency |
| | Payment Success Rate | Successful payments ÷ payments | % |
| | Refunded Payments | Count of refunded payments | Whole number |
| 📦 Inventory | Stock On Hand | `QUANTITY_ON_HAND` on the latest snapshot date (`LASTNONBLANK`) | Whole number |
| | Inventory Value | `INVENTORY_VALUE` on the latest snapshot date | Currency |
| | Items To Reorder | Store-products with `REORDER_NEEDED` on the latest snapshot date | Whole number |

Reference totals after the first full load: Net Sales **5,246,770.71** · Orders **13,142** · Units **65,431** ·
Customers **1,898** · Gross Margin **41.07 %** · Return Rate **3.63 %** · Payment Success **97.16 %** · Stock **11,537**.

---

## 7. Refresh

```mermaid
flowchart LR
    A["gold_load ✅"] --> B["Power BI Desktop<br/>Home → Refresh"] --> C["Save .pbix"] --> D["feature branch → PR → dev"]
    classDef a fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef b fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    classDef c fill:#F1F3F5,stroke:#212529,color:#1b1b1b
    class A a
    class B,C b
    class D c
```

After a refresh the **Last refresh** line at the bottom left of every page shows when it ran (CST).

To point the model at another workspace: *Transform data → Data source settings → Change source* (hostname and
HTTP path), sign in with your own token, *Refresh*. See [`powerbi/README.md`](../powerbi/README.md).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
