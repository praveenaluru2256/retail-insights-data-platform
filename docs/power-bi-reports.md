# 📊 Power BI reports

> Eight report pages on the [semantic model](semantic-model.md), one per business question. Every page shares the
> same header, filters and theme, so it reads like one product.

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
| Bar charts | Category on axis and legend → one colour per bar; legend off, data labels on |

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
