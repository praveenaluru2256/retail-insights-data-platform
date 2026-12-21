# Stage Layer

`landing` (files) ─► **`stage`** (Delta, current delivery) ─► `bronze` ─► `silver` ─► `gold`

Stage is the first table copy of what the source delivered. It keeps business columns
**exactly as delivered** (all `STRING`, source column order) and adds a fixed set of LH
(lineage / housekeeping) columns. No typing, cleansing or de-duplication happens here.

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

Business columns first, then these nine, always in this order:

| # | Column | Type | Value | Why |
|---|---|---|---|---|
| 1 | `lh_row_id` | STRING | `sha2(source_system \| file name \| row num, 256)` | Unique, **deterministic** id: reloading the same file gives the same ids, so reruns are detectable |
| 2 | `lh_batch_id` | STRING | Job run id (`RunContext.run_id`) | Everything loaded by one run; links to `metadata.execution_log.run_id` |
| 3 | `lh_source_system` | STRING | `object_config.source_system` (`retail_pos`) | Distinguish sources when more are added |
| 4 | `lh_source_file_name` | STRING | e.g. `customers_20260103.csv` | Trace a row to its file (file lives in `archive/` after load) |
| 5 | `lh_src_change_dts` | TIMESTAMP | First non-null of `change_ts_columns` (`cdc_ts`, then `updated_at`) | When the row changed in the source; ordering and watermarking downstream |
| 6 | `lh_source_row_num` | BIGINT | 1-based data row position in the file | Point the source team to the exact record |
| 7 | `lh_delete_flag` | BOOLEAN | `cdc_op = cdc_delete_value ('D')` | Deletes travel as rows; Bronze applies them |
| 8 | `lh_loaded_dts` | TIMESTAMP | `current_timestamp()` at write | Freshness / SLA |
| 9 | `lh_delivery_mode` | STRING | `FULL` / `INCREMENTAL` / `CDC` | Tells Bronze how to apply the batch |

Other LH columns (`lh_execution_id`, `lh_record_hash`, `lh_key_hash`, `lh_cdc_operation`, …) are
deferred to later layers.

## Delivery modes

| Mode | Source sends | Stage | Bronze (later) |
|---|---|---|---|
| `FULL` | complete snapshot | load all rows, `lh_delete_flag = false` | replace; keys missing from snapshot = deletes |
| `INCREMENTAL` | new / changed rows, no flag | load rows | upsert by `primary_keys` |
| `CDC` | rows with `cdc_op` I/U/D | load rows, `lh_delete_flag` from `cdc_op` | merge inserts, updates, deletes |

`object_config.delivery_mode` is the default (`CDC` for all retail_pos objects). Files under
`load_type=full` are always `FULL`.

## Stage behaviour

- One table per object: `retail_insights.stage.<object>` (`object_config.stage_table`).
- Holds **only the current delivery**: each run replaces the object's stage rows with the newly
  discovered files (Phase 4.3). History lives in `archive/` and, later, in Bronze.
- Stage table columns are generated from the landing files (CSV header, first JSON line, Parquet
  schema), in source order. Columns that only appear in incremental files (`cdc_op`, `cdc_ts`)
  are included and are NULL for full loads.
- Schema drift: a new source column is added with `ALTER TABLE ADD COLUMNS` (appended after the
  LH columns); columns are never dropped.

## Setup

Run `notebooks/stage/00_setup_stage_layer.py` from the Git folder, then
`sql/validation/phase4_1_stage_design_checks.sql`.
