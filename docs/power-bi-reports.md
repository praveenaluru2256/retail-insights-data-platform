# 📊 Power BI reports

> An Executive Summary and eight business pages on the [semantic model](semantic-model.md), one per business question, plus four
> **Pipeline Ops** pages that track the platform itself from the [metadata tables](metadata-framework.md).
> Every page shares the same layout and theme, so it reads like one product, and each business page has its own colour
> family, so the pages are easy to tell apart at a glance.

---

## 1. Page map

```mermaid
flowchart TB
    HOME["🏠 Sales Overview"]
    HOME --- P["🛍️ Product Performance"]
    HOME --- S["🏬 Store and Region"]
    HOME --- C["👥 Customer Insights"]
    HOME --- PR["🏷️ Promotions"]
    HOME --- R["↩️ Returns"]
    HOME --- PA["💳 Payments"]
    HOME --- I["📦 Inventory"]

    classDef home fill:#1F3A68,stroke:#1F3A68,color:#ffffff
    classDef p1 fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef p2 fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef p3 fill:#FFE8CC,stroke:#F08C00,color:#1b1b1b
    classDef p4 fill:#C3FAE8,stroke:#0CA678,color:#1b1b1b
    classDef p5 fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    class HOME home
    class P,S p1
    class C,PR p2
    class R p5
    class PA p4
    class I p3
```

| Page | Question it answers | KPI cards | Visuals |
|---|---|---|---|
| ⭐ Executive Summary | How is the business – and the platform behind it – doing right now? | Net Sales, Orders, GM %, AOV, Return Rate, Payment Success, Run Success %, DQ Pass % | Net sales and gross margin by month (line), sales by region (bar), sales by channel (donut), monthly orders by channel (stacked column), sales by category (treemap), data freshness by layer (table) |
| 🏠 Sales Overview | How are we doing overall? | Net Sales, Orders, Customers, AOV, GM % | Monthly trend (area), sales by channel (donut), orders by weekday (column), gross margin vs **40 % target** (gauge) |
| 🛍️ Product Performance | What sells, and at what margin? | Net Sales, Gross Margin, GM %, Units, Discount | Sales by category (bar), top products (table), subcategory (treemap), units by price band (column) |
| 🏬 Store and Region | Which stores and regions lead? | Net Sales, GM %, Orders, AOV, Return Rate | Sales by region (bar), store ranking (table), store type (donut), store size (column), region funnel |
| 👥 Customer Insights | Who are our customers? | Net Sales, Orders, AOV, Customers, Promo Sales % | Sales by state (bar), top customers (table), gender (pie), monthly sales vs customers (combo) |
| 🏷️ Promotions | Do promotions pay off? | Net Sales, Orders, Promo Sales %, Discount, GM % | Sales and orders by promotion type, promotion results table, monthly discounts (ribbon) |
| ↩️ Returns | What comes back, and why? | Net Sales, Returned Units, Refund Amount, Return Rate, Units | Returns by reason (bar), most returned products (table), status (donut), cumulative refunds (waterfall) |
| 💳 Payments | How do customers pay? | Net Sales, Payments (all statuses), Success Rate, Refunded, Orders | Amount by method (bar) and status (donut), success rate vs **98 % target** (gauge), method × status (matrix) |
| 📦 Inventory | What is on the shelves? | Net Sales, Stock On Hand, Inventory Value, Items To Reorder, Units | Value by category (bar), stock by store (table), value by region (treemap), stock status (donut) |

---

## 2. Page layout (every page)

Canvas **1280 × 790**. The header is identical on all pages; slicers are **synced**, so a filter set on one page
applies to all eight.

```mermaid
flowchart TB
    subgraph H["Header (same on every page)"]
        direction LR
        T["🟦 Title bar<br/>Retail Insights | Page"] ~~~ N["🔘 Page navigation buttons (8)"]
    end
    subgraph F["Synced slicers"]
        direction LR
        Y["Year ▾"] ~~~ M["Month ▾"] ~~~ RG["Region ▾"] ~~~ CH["Channel ▾"]
    end
    K["🟨 KPI card – 5 tiles"]
    subgraph R2["Row 2"]
        direction LR
        V1["Visual"] ~~~ V2["Visual"]
    end
    subgraph R3["Row 3"]
        direction LR
        V3["Visual"] ~~~ V4["Visual"] ~~~ V5["Visual"]
    end
    H --> F --> K --> R2 --> R3

    classDef title fill:#1F3A68,stroke:#1F3A68,color:#ffffff
    classDef nav fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef slicer fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef kpi fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef vis fill:#FFFFFF,stroke:#868E96,color:#1b1b1b
    class T title
    class N nav
    class Y,M,RG,CH slicer
    class K kpi
    class V1,V2,V3,V4,V5 vis
```

| Area | Position (X, Y, W × H) | Content |
|---|---|---|
| Title bar | 20, 8, 440 × 54 | Navy text box `#1F3A68`, white 16 pt bold |
| Navigation | 470, 8, 800 × 54 | Page navigator; selected page navy with white text |
| Slicers | Y 70, H 56, four × W 300 | Year · Month · Region · Channel (dropdown, synced, *Select all*) |
| KPI card | 20, 130, 1240 × 130 | New card visual, 5 tiles, pale per-tile colours |
| Row 2 | Y 270, H 245 | Two visuals of 615 wide |
| Row 3 | Y 525, H 245 | Thirds (405), or 405 + 823, or halves |

---

## 3. Theme

| Element | Value |
|---|---|
| Base theme | Elektra (vivid), customised |
| Visual titles | Segoe UI Bold 14, navy `#1F3A68` |
| Page background | Soft blue `#D4E3F7` |
| Wallpaper | Navy `#1F3A68` |
| Visuals | White background, border on, 10 px rounded corners |
| KPI tiles | Blue, purple, orange, teal, red (pale) |
| Bar and column charts | One colour per chart from the page's colour family; legend off, data labels on |
| Donut, pie, treemap, ribbon | Theme palette: indigo `#4C6EF5`, orange `#F76707`, teal `#12B886`, pink `#E64980`, violet `#7950F2`, yellow `#FAB005`, cyan `#15AABF`, lime `#82C91E` |
| Table and matrix headers | Page colour, white text |

---

## 4. Design choices

| Choice | Why |
|---|---|
| One business question per page | A reader finds the answer without hunting |
| Same header and filters everywhere | Navigation and filters feel like one app |
| KPI cards first, detail below | Top-down reading: number → trend → breakdown |
| Targets on gauges (40 % margin, 98 % payment success) | A number means more next to a goal |
| Promotion-type charts leave out *no promotion* | Real promotions stay comparable; "No promotion" stays visible in the results table and Promo Sales % |
| Full numbers on small donut slices | `263` reads better than `0K` |
| "Payments (all statuses)" label | Explains why payments exceed Net Sales (pending and refunded included) |

## 5. Known limits

- The new card visual has no display-unit setting, so KPI tiles round (13K, 2K).
- `Unknown` category / `N/A` store size come from gold unknown members and the online store.
- The Year slicer lists the whole date table (2020–2030).
- Items To Reorder uses the latest inventory snapshot only.

---

## 6. Pipeline Ops pages (metadata tracking)

Four pages read the `retail_insights.metadata` tables, so the people who run the platform see run health, data
quality, freshness and errors next to the business numbers. They have their own navigation bar (the four ops
pages only) and their own slicers, which are **not** synced with the business slicers.

```mermaid
flowchart LR
    subgraph M["retail_insights.metadata"]
        direction TB
        EL["execution_log"]
        DR["dq_results"]
        OS["object_state + object_config"]
        EE["execution_error"]
        SQ["silver_quarantine"]
        BL["batch_log"]
        DL["dq_logs"]
    end
    subgraph PQ["Power Query (Import, times in CST)"]
        direction TB
        R["Ops Runs"]
        D["Ops DQ Results"]
        O["Ops Object Status"]
        E["Ops Errors"]
        Q["Ops Quarantine"]
        B["Ops Batches"]
        L["Ops DQ Logs"]
    end
    subgraph PG["Report pages"]
        direction TB
        P1["🩺 Pipeline Health"]
        P2["✅ Data Quality Scorecard"]
        P3["⏱️ Watermarks & Freshness"]
        P4["🚨 Errors & Quarantine"]
    end
    EL --> R --> P1
    DR --> D --> P2
    OS --> O --> P3
    BL --> B --> P3
    EE --> E --> P4
    SQ --> Q --> P4
    DL --> L

    classDef src fill:#E7F5FF,stroke:#1C7ED6,color:#1b1b1b
    classDef pq fill:#FFF4E6,stroke:#F08C00,color:#1b1b1b
    classDef pg fill:#1F3A68,stroke:#1F3A68,color:#ffffff
    class EL,DR,OS,EE,SQ,BL,DL src
    class R,D,O,E,Q,B,L pq
    class P1,P2,P3,P4 pg
```

| Page | Question it answers | Slicers | KPI cards | Visuals |
|---|---|---|---|---|
| 🩺 Pipeline Health | Are the hourly loads running and succeeding? | Layer, Object, Run Status, Run Date | Total Runs, Run Success %, Failed Runs, Avg Run Duration (sec), Rows Inserted, Last Run (CST) | Runs by layer and status (column), daily runs vs failures (line), latest object runs (table) |
| ✅ Data Quality Scorecard | Is the data passing its checks? | Layer, Object, Severity, Check Date | DQ Checks, DQ Passed, DQ Pass %, DQ Errors Failed, DQ Warnings Failed | DQ pass % by layer (bar), checks by rule group and status (stacked column), daily DQ pass % (line), failed checks to review (table, `STATUS = FAILED`) |
| ⏱️ Watermarks & Freshness | How fresh is every table, and where is each load up to? | Layer, Source System, Object, Last Status | Objects Tracked, Objects With Failures, Max Hours Since Success, Batches Allocated | Hours since last success by object (bar), objects by layer and last status (column), watermark and freshness by object (table) |
| 🚨 Errors & Quarantine | What broke, and which records are held back? | Error Layer, Error Severity, Quarantine Object, Quarantine Status | Errors Logged, Critical Errors, Quarantine Waiting, Quarantine Exhausted, Quarantine Resolved | Errors by type and severity (column), quarantined records by object (stacked bar), daily errors (column), error details and quarantined records (tables) |

### Ops queries

| Query | Source | Added columns |
|---|---|---|
| Ops Runs | `execution_log` | `START_CST`, `END_CST`, `DURATION_SEC`, `RUN_DATE`, `RUN_HOUR` |
| Ops Object Status | `object_state` ⟕ `object_config` (OBJECT_ID, LAYER) | `SOURCE_SYSTEM`, `TARGET_TABLE`, `LAST_EXECUTION_STATUS`, `WATERMARK_CST` (epoch-ms watermarks only), `WATERMARK_TYPE` (EPOCH MS / COMMIT VERSION / BATCH ID), `LAST_SUCCESS_CST`, `HOURS_SINCE_SUCCESS` |
| Ops DQ Results | `dq_results` | `CHECKED_CST`, `CHECK_DATE`, `LAYER` (schema prefix of `TARGET_TABLE`) |
| Ops DQ Logs | `dq_logs` | `STARTED_CST`, `RUN_DATE`, `LAYER` |
| Ops Errors | `execution_error` | `CREATED_CST`, `ERROR_DATE`, `MESSAGE_SHORT` |
| Ops Quarantine | `silver_quarantine` (without the `RECORD` payload) | `FIRST_SEEN_CST`, `LAST_ATTEMPT_CST`, `RESOLVED_CST` |
| Ops Batches | `batch_log` | `CREATED_CST`, `BATCH_DATE` |

All timestamps are stored in UTC; the queries add `*_CST` columns (UTC − 6 h) so the pages match the
America/Chicago job schedules. The only relationship is `Ops Errors[EXECUTION_ID]` → `Ops Runs[EXECUTION_ID]`.

### Ops measures

| Table | Measure | DAX |
|---|---|---|
| Ops Runs | Total Runs | `COUNTROWS('Ops Runs')` |
| | Succeeded Runs / Failed Runs | `CALCULATE([Total Runs], 'Ops Runs'[STATUS] = "SUCCEEDED" / "FAILED") + 0` |
| | Run Success % | `DIVIDE([Succeeded Runs], [Succeeded Runs] + [Failed Runs])` (skipped runs left out) |
| | Avg Run Duration (sec) | `ROUND(AVERAGE('Ops Runs'[DURATION_SEC]), 1)` |
| | Rows Inserted / Rows Updated | `SUM(...) + 0` |
| | Last Run (CST) | `MAX('Ops Runs'[START_CST])`, format `m/d HH:mm` so the card shows the full time |
| Ops DQ Results | DQ Checks / DQ Passed | `COUNTROWS`, `STATUS = "PASSED"` |
| | DQ Pass % | `DIVIDE([DQ Passed], [DQ Checks] - skipped checks)` |
| | DQ Errors Failed / DQ Warnings Failed | `STATUS = "FAILED"` and `SEVERITY = "ERROR"` / `"WARN"` |
| Ops Object Status | Objects Tracked | `COUNTROWS('Ops Object Status')` |
| | Objects With Failures | `CONSECUTIVE_FAILURES > 0` |
| | Max Hours Since Success | `MAX('Ops Object Status'[HOURS_SINCE_SUCCESS])` |
| Ops Errors | Errors Logged / Critical Errors | `COUNTROWS`, `SEVERITY = "CRITICAL"` |
| Ops Quarantine | Quarantine Waiting / Exhausted / Resolved | `STATUS = "OPEN"` / `"EXHAUSTED"` / `"RESOLVED"` |
| Ops Batches | Batches Allocated | `COUNTROWS('Ops Batches')` |

### Reading the ops pages

- **Max Hours Since Success** above 1–2 hours means an object has not loaded for a few hourly runs: check
  its `LAST_EXECUTION_STATUS` and the Errors & Quarantine page.
- **Quarantine Exhausted** rows have used all their retries; they need a fix in the source or the bronze data,
  then they are picked up again.
- The ops pages show what was in the metadata tables at the last **Refresh**.

---

## 7. Footer: last refresh and ownership

Bottom left of every page: **Last refresh: MM/DD/YYYY HH:MM AM/PM CST** – the card reads the measure
`Last Refresh (CST)` from the calculated table `Refresh Info`, which Power BI rebuilds on each refresh, so it always
shows when the data was last pulled from gold. (The *Last Run (CST)* card on Pipeline Health is different: it is
the last pipeline run in Databricks.)

Bottom right of every page, a small footer: **© 2026 Praveen Aluru · Retail Insights Data Platform · All
rights reserved · view only**. The page screenshots in `docs/images/` carry the same notice plus a light
"© Praveen Aluru" watermark.

## 8. Colours

| Use | Colour |
|---|---|
| Title bars, navigation, headers, "Net Sales" series | navy `#1F3A68` |
| Succeeded / passed / success | green `#2F9E44` |
| Failed | red `#E03131` |
| Error severity | orange `#F76707` |
| Warning, reload, quarantine waiting | amber `#F59F00` |
| Critical | dark red `#C92A2A` |
| Skipped | grey `#ADB5BD` |
| Channels: store / online / mobile | navy / pink `#D6336C` / amber |

### Page colour families

| Page | Family | Charts |
|---|---|---|
| Sales Overview | Blue / cyan | area `#1C7ED6`, column `#15AABF`, gauge `#1864AB` |
| Product Performance | Green / lime | bar `#2F9E44`, column `#82C91E`, table header `#2B8A3E` |
| Store and Region | Orange / amber | bar `#E8590C`, column `#FAB005`, funnel `#FD7E14`, table header `#D9480F` |
| Customer Insights | Purple + pink | bar `#7048E8`, combo columns `#9775FA` and line `#F06595`, table header `#5F3DC4` |
| Promotions | Rose | bar `#D6336C`, table header `#A61E4D` |
| Returns | Red | bar `#E03131`; waterfall up `#FA5252`, down `#40C057`, total `#5C7CFA`; table header `#C92A2A` |
| Payments | Teal | bar `#0C8599`, gauge `#099268`, matrix header `#0B7285` |
| Inventory | Gold | bar `#F08C00`, table header `#E67700` |

The Executive Summary keeps navy with the channel colours above, and the four Pipeline Ops pages keep the status
colours.

Status colours are bound to the values (not to their position), so a new status keeps its meaning in every chart.

Screenshots of every page: [docs/images](images/).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
