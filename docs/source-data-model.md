# Source Data Model – `retail_pos`

The simulated point-of-sale / e-commerce system that feeds the platform.

## Entity relationships

```
suppliers 1──* products *──1 (category)          promotions 1──* orders
                 │                                                │
                 │ 1                                              │
                 *                                                │
customers 1──* orders 1──* order_items *──1 products              │
                 │  1──1 payments                                 │
                 │  *──1 stores 1──* inventory *──1 products      │
                 └──* returns *──1 order_items                    │
```

| Entity | Format | Business key | Grain | Full rows | Change pattern (daily CDC) |
|---|---|---|---|---|---|
| suppliers | CSV | `supplier_id` | one supplier | 40 | rating updates (day 2), new supplier (day 6) |
| products | JSON Lines | `product_id` | one product | 300 | new products, **price changes** (SCD2), discontinued = **delete** |
| stores | CSV | `store_id` | one store (S025 = Online) | 25 | **manager change** (SCD1, day 3), new store (day 5) |
| customers | CSV | `customer_id` | one customer | 2,000 (+5 dup) | new customers, **address / email changes** (SCD2), account closed = **delete** |
| promotions | JSON Lines | `promotion_id` | one campaign | 24 | New Year sale (day 1), extended (day 4) |
| orders | Parquet | `order_id` | one order header | 12,000 (+10 dup) | new orders, **status progression**, test orders = **delete** |
| order_items | Parquet | `order_item_id` | one order line | 27,271 | new lines, deletes with parent order |
| payments | CSV | `payment_id` | one payment per order | 12,000 | new, PENDING→COMPLETED, CANCELLED→REFUNDED, deletes |
| inventory | CSV | `store_id` + `product_id` | stock per store per product | 7,500 | quantity changes after sales and restocks, opening stock for new store |
| returns | JSON Lines | `return_id` | one returned order line | 1,238 | new requests, REQUESTED→REFUNDED / REJECTED |

## File conventions

Every delivery is **incremental** and lands in `load_type=incremental/`; there is no `load_type=full` folder.
The first delivery (the baseline) simply holds every row.

| Item | Baseline delivery (first incremental) | Daily incremental |
|---|---|---|
| Path | `load_type=incremental/load_date=2025-12-31/` | `load_type=incremental/load_date=2026-01-0N/` |
| Content | all rows as of 2025-12-31 | only rows that changed that day |
| CDC columns | none | `cdc_op` (`I` / `U` / `D`) and `cdc_ts` |
| Update rows | – | full after-image of the row |
| Delete rows | – | last known image of the row |
| No changes that day | – | **no file is sent** (e.g. stores on most days) |

Every row has `created_at` and `updated_at` (source timestamps). `updated_at` is the natural
watermark column; `cdc_ts` equals `updated_at` on incremental rows.

Timestamps are `YYYY-MM-DD HH:MM:SS` (no time zone; source system local time). Dates are `YYYY-MM-DD`.

## Business rules built into the data

- Store orders are `COMPLETED` immediately; online orders move `PLACED → SHIPPED → DELIVERED`,
  about 5% of `PLACED` orders become `CANCELLED` (their payment becomes `REFUNDED`).
- `subtotal_amount − discount_amount = Σ order_items.line_total`; `tax_amount` = 8.25% of that;
  `total_amount` = net + tax = `payments.amount`.
- Promotions apply to orders placed within `start_date..end_date`, for the promotion's category or `ALL`.
- Returns happen 3–30 days after delivery; `refund_amount` = line_total / quantity × return_quantity.
- Order volume is seasonal: November ×1.4, December ×1.8, weekends ×1.25.

## Deliberate data-quality problems

### Row-level (inside valid files → fixed or rejected in Silver, Phase 5)

| Entity | Problem | Rows | Expected handling |
|---|---|---|---|
| customers | email upper-case with spaces | 8 (+1 on 2026-01-03) | trim + lower-case |
| customers | null email | 4 | keep, flag |
| customers | `signup_date` as MM/DD/YYYY | 6 | parse multiple formats |
| customers | exact duplicate rows | 5 | dedupe on `customer_id` |
| customers | `zip_code` with leading zero (e.g. `07139`) | many | read as **string**, never infer as int |
| products | null category / negative price | 2 / 1 | default 'Unknown' / reject |
| suppliers | null contact_email | 1 | keep, flag |
| promotions | end_date before start_date | 1 | reject |
| orders | null customer_id / duplicate rows | 3 / 10 | reject / dedupe |
| order_items | quantity ≤ 0 | 8 (+1 on 2026-01-03) | reject |
| payments | lower-case method / negative amount | 6 / 3 | upper-case / reject |
| returns | refund greater than line total | 2 | flag for review |
| inventory | negative quantity_on_hand | 4 | reject |

### File-level (→ routed to `error/` by Bronze, Phase 4)

| File | Failed check |
|---|---|
| `payments/…/load_date=2026-01-03/payment_20260103.csv` | 2 – entity in name doesn't match folder |
| `customers/…/load_date=2026-01-02/customers_20260231.csv` | 3 – not a real date |
| `returns/…/load_date=2026-01-04/returns_20260105.json` | 4 – file date ≠ `load_date` |
| `orders/…/load_date=2026-01-02/orders_20260102.csv` | 7 – CSV where Parquet expected |
| `stores/…/load_date=2026-01-06/stores_20260106.csv` | 8 – empty file |

The full inventory of generated files, row counts and I/U/D counts is written to
`_metadata/files.csv` each time the generator runs.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
