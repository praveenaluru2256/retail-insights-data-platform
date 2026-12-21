# Stage Layer

`landing` (files) ─► **`stage`** (Delta, current delivery) ─► `bronze` ─► `silver` ─► `gold`

Stage is the first table copy of what the source delivered: a fixed set of LH (lineage /
housekeeping) columns **first**, then the business columns **exactly as delivered** (all
`STRING`, source column order). No typing, cleansing or de-duplication happens here.

## Phase 4 tracker

| Sub-phase | Scope | Status |
|---|---|---|
| 4.1 | Stage design: schema, `object_config` upgrade, LH columns, stage tables | Done |
| 4.2 | File discovery + 8 file checks, bad files → `error/` | Done |
| 4.3 | Landing → Stage load for every delivery mode | Done |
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

## File checks before Stage (Phase 4.2)

`notebooks/stage/01_validate_landing_files.py` uses `framework/landing.py`:

1. **Discover** – every file under `raw/retail_pos/<object>/`, ordered by `load_date`, then
   `full` before `incremental`, so deliveries are processed in the order they happened.
2. **Check** – the 8 rules from [architecture.md](architecture.md#2-aws-s3-design). Every failed
   rule is reported, not just the first, so one fix-up covers them all.
3. **Route** – a bad file moves to `error/<same sub-path>`; good files stay in `raw/` for the
   Stage load. `archive/` is only used after a successful load (Phase 4.4).
4. **Log** – one `metadata.error_log` row per failed rule (`FILE_VALIDATION`, `FILE_CHECK_<n>`,
   `layer = STAGE`, `source_file` = original path) and one `notification_log` row per object.
5. **S3** – Free Edition cannot write to S3, so the notebook prints the matching
   `aws s3 mv` commands; run them in AWS CloudShell (no extra cost).

| Setting | Effect |
|---|---|
| `dry_run = true` (default) | Report only: nothing moved, nothing logged |
| `dry_run = false` | Move bad files, write error_log and notification_log |

Re-runs are safe: a moved file is no longer in `raw/`, so it is never checked or logged twice.
To re-deliver a fixed file, drop the corrected file into `raw/` and run again.

Expected result on the generated data (5 bad files):

| File | Failed check |
|---|---|
| `payments/…/load_date=2026-01-03/payment_20260103.csv` | 2 – entity ≠ folder |
| `customers/…/load_date=2026-01-02/customers_20260231.csv` | 3 – not a real date |
| `returns/…/load_date=2026-01-04/returns_20260105.json` | 4 – file date ≠ load_date |
| `orders/…/load_date=2026-01-02/orders_20260102.csv` | 7 – csv, config expects parquet |
| `stores/…/load_date=2026-01-06/stores_20260106.csv` | 8 – empty file |

## Loading Stage (Phase 4.3)

`notebooks/stage/02_load_stage.py` uses `framework/stage_load.py`:

1. Runs the 4.2 file checks first (a bad file can never reach Stage).
2. **Pending files** = valid files in `raw/` with no `SUCCEEDED` STAGE row in `execution_log`
   (`reload_all = true` ignores that and reloads everything still in `raw/`).
3. Reads each file **as delivered** – CSV/JSON/Parquet, every business value cast to STRING
   (leading zeros, bad dates and odd values are kept exactly as sent).
4. Adds the 9 LH columns in front:

| Column | Value |
|---|---|
| `lh_row_id` | 1, 2, 3 … across the run's files for the object (FULL rows first) |
| `lh_batch_id` | run id (job run id, or `manual-<uuid>` interactively) |
| `lh_source_row_num` | data row number inside the file |
| `lh_source_system` | `object_config.source_system` |
| `lh_source_file_name` | object name (`customers`, …); the physical file is `execution_log.source_file` |
| `lh_src_change_dts` | first parseable of `change_ts_columns` (`cdc_ts`, then `updated_at`) |
| `lh_delete_flag` | `cdc_op = 'D'` (any case), otherwise false |
| `lh_delivery_mode` | FULL for `load_type=full`, else the object's mode (INCREMENTAL) |
| `lh_loaded_dts` | `current_timestamp()` |

5. First file of the run **overwrites** the table (atomic), later files **append**. Stage = the
   deliveries of the latest run, one `lh_batch_id`.
6. One `execution_log` row per file: `rows_inserted`, `rows_deleted` (= rows the source flagged
   deleted), `watermark_after` (INCREMENTAL only). `object_state` advances; watermarks never go back.
7. A file that fails after retries stops that object's later files (no out-of-order deliveries);
   other objects carry on and the notebook fails at the end.

Result on the generated data (65 files, 66,241 rows, 43 deletes):

| Object | Files | Rows | Flagged deleted |
|---|---|---|---|
| suppliers | 3 | 43 | 0 |
| stores | 3 | 27 | 0 |
| promotions | 3 | 26 | 0 |
| products | 8 | 337 | 2 |
| customers | 8 | 2,171 | 3 |
| orders | 8 | 12,621 | 9 |
| order_items | 8 | 28,107 | 20 |
| payments | 8 | 12,373 | 9 |
| returns | 8 | 1,345 | 0 |
| inventory | 8 | 9,191 | 0 |

## Setup

1. `notebooks/stage/00_setup_stage_layer.py`, then `sql/validation/phase4_1_stage_design_checks.sql`.
2. `notebooks/stage/01_validate_landing_files.py`, then `sql/validation/phase4_2_file_validation_checks.sql`.
3. `notebooks/stage/02_load_stage.py`, then `sql/validation/phase4_3_stage_load_checks.sql`.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `ImportError: cannot import name ...` right after a Git pull | Python kept the previous version of `retail_insights` in memory | Notebooks now clear cached `retail_insights` modules before importing; on older copies use **Run → Restart Python** |
| Git folder shows notebooks as changed after running them | Databricks adds the serverless `environment_version` header | Header is committed in every notebook; discard any remaining change |
| `No csv files found under .../raw/retail_pos/<object>` | Landing files not in the volume | Re-run `notebooks/landing/01_extract_landing_zip` |

