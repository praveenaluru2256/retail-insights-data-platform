# Stage Layer

`landing` (files) ─► **`stage`** (Delta, current delivery) ─► `bronze` ─► `silver` ─► `gold`

Stage is the first table copy of what the source delivered: a fixed set of LH (lineage /
housekeeping) columns **first**, then the business columns **exactly as delivered** (all
`STRING`, source column order). No typing, cleansing or de-duplication happens here.

## Phase 4 tracker

| Sub-phase | Scope | Status |
|---|---|---|
| 4.1 | Stage design: schema, `object_config` upgrade, LH columns, stage tables | Done |
| 4.2 | File discovery + 8 file checks, bad files → `error/` | Planned |
| 4.3 | Landing → Stage load for every delivery mode | Planned |
| 4.4 | Archive, reruns, retries, recovery | Planned |
| 4.5 | Stage validation, docs, PR | Planned |
| 4.6+ | Stage → Bronze | Planned |

## LH columns in Stage

The nine LH columns are always the **first** columns of every stage table, followed by the
business columns as delivered:

| # | Column | Type | Value | Example |
|---|---|---|---|---|
| 1 | `lh_row_id` | BIGINT | Record sequence 1, 2, 3 … within the load | `1`, `2`, `3` |
| 2 | `lh_batch_id` | STRING | One id per pipeline run; all rows of that run share it (= `execution_log.run_id`) | `987654321` |
| 3 | `lh_source_row_num` | BIGINT | Row number inside the source file (1 = first data row) | `57` |
| 4 | `lh_source_system` | STRING | System of record (`object_config.source_system`) | `SALESFORCE` |
| 5 | `lh_source_file_name` | STRING | Source feed (object) the row came from; the exact file is in `metadata.execution_log.source_file` for the same `lh_batch_id` | `customers`, `products`, `orders` |
| 6 | `lh_src_change_dts` | TIMESTAMP | When the record changed in the source: `cdc_ts`, else `updated_at` | `2026-01-03 14:22:10` |
| 7 | `lh_delete_flag` | BOOLEAN | `false` by default; `true` when the source deleted the record (`cdc_op = D`) | `false` |
| 8 | `lh_delivery_mode` | STRING | `FULL` (full snapshot) or `INCREMENTAL` | `INCREMENTAL` |
| 9 | `lh_loaded_dts` | TIMESTAMP | Current timestamp when the row was loaded into Stage | `2026-12-21 21:05:00` |

Other LH columns (`lh_execution_id`, `lh_record_hash`, `lh_key_hash`, …) are deferred to later layers.

### Systems of record (`lh_source_system`)

| Object | System | Role |
|---|---|---|
| customers | `SALESFORCE` | CRM customer master |
| promotions | `SALESFORCE_MC` | Marketing Cloud campaigns |
| products | `SAP_S4HANA` | ERP product master |
| suppliers | `SAP_ARIBA` | Procurement supplier master |
| stores | `WORKDAY` | Organisation: stores and store managers |
| orders, order_items, returns | `ORACLE_XSTORE` | Point of sale |
| payments | `ADYEN` | Payment gateway |
| inventory | `MANHATTAN_WMS` | Warehouse management |

## Delivery modes

| Mode | Source sends | Stage | Bronze (later) |
|---|---|---|---|
| `FULL` | full snapshot: every row, every delivery | load all rows, `lh_delete_flag = false` | replace; keys missing from the snapshot = deletes |
| `INCREMENTAL` | only rows that are new, changed or deleted since the last delivery | load rows; `lh_delete_flag = true` where `cdc_op = D` | upsert by `primary_keys`, apply deletes |

`object_config.delivery_mode` is the default (`INCREMENTAL` for all objects). Files under
`load_type=full` are always `FULL`. `CDC` / `DELTA` are accepted as aliases of `INCREMENTAL`.

## Business columns delivered by the sources

Every object already carries its keys, audit timestamps and delta (change) columns:

| Object | Ids (PK first, then FKs) | Created / last modified | Delta columns |
|---|---|---|---|
| customers | customer_id | created_at, updated_at | cdc_op, cdc_ts |
| products | product_id, supplier_id | created_at, updated_at | cdc_op, cdc_ts |
| stores | store_id | created_at, updated_at | cdc_op, cdc_ts |
| suppliers | supplier_id | created_at, updated_at | cdc_op, cdc_ts |
| promotions | promotion_id | created_at, updated_at | cdc_op, cdc_ts |
| orders | order_id, customer_id, store_id, promotion_id | created_at, updated_at | cdc_op, cdc_ts |
| order_items | order_item_id, order_id, product_id | created_at, updated_at | cdc_op, cdc_ts |
| payments | payment_id, order_id | created_at, updated_at | cdc_op, cdc_ts |
| inventory | store_id + product_id | created_at, updated_at | cdc_op, cdc_ts |
| returns | return_id, order_id, order_item_id, product_id, customer_id | created_at, updated_at | cdc_op, cdc_ts |

`cdc_op` / `cdc_ts` exist only in incremental files and are NULL for full snapshots.

## Stage behaviour

- One table per object: `retail_insights.stage.<object>` (`object_config.stage_table`).
- Holds **only the current delivery**: each run replaces the object's stage rows with the newly
  discovered files (Phase 4.3). History lives in `archive/` and, later, in Bronze.
- Column order: the 9 LH columns first, then business columns generated from the landing files
  (CSV header, first JSON line, Parquet schema) in source order. Columns that only appear in
  incremental files (`cdc_op`, `cdc_ts`) are included and are NULL for full loads.
- Schema drift: a new source column is added with `ALTER TABLE ADD COLUMNS` at the end of the
  table, so the LH block always stays first; columns are never dropped.

## Setup

Run `notebooks/stage/00_setup_stage_layer.py` from the Git folder, then
`sql/validation/phase4_1_stage_design_checks.sql`.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `ImportError: cannot import name ...` right after a Git pull | Python kept the previous version of `retail_insights` in memory | Notebooks now clear cached `retail_insights` modules before importing; on older copies use **Run → Restart Python** |
| Git folder shows notebooks as changed after running them | Databricks adds the serverless `environment_version` header | Header is committed in every notebook; discard any remaining change |
| `No csv files found under .../raw/retail_pos/<object>` | Landing files not in the volume | Re-run `notebooks/landing/01_extract_landing_zip` |

