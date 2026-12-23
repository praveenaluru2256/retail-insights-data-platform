# Stage Layer

`landing` (files) ─► **`stage_<system>`** (Delta, latest run) ─► `bronze` ─► `silver` ─► `gold`

Stage is the first table copy of what the source delivered: a fixed set of LH (lineage /
housekeeping) columns **first**, then the business columns **exactly as delivered** (all
`STRING`, source column order). No typing, cleansing or de-duplication happens here.

## Phase 4 tracker

| Sub-phase | Scope | Status |
|---|---|---|
| 4.1 | Stage design: schema, `object_config` upgrade, LH columns, stage tables | Done |
| 4.2 | File discovery + 3 file checks, bad files → `error/` | Done |
| 4.3 | Landing → Stage load for every delivery mode | Done |
| 4.4 | Daily deliveries, archive, reruns, retries, recovery | Done |
| 4.5 | Stage validation, docs, PR | Planned |
| 4.6+ | Stage → Bronze | Planned |

## LH columns in Stage

The eleven LH columns are always the **first** columns of every stage table, followed by the
business columns as delivered. **Every stage column name is UPPER CASE** (LH and business columns).

| # | Column | Type | Value | Example |
|---|---|---|---|---|
| 1 | `LH_ROW_ID` | BIGINT | Record sequence 1, 2, 3 … unique within the table; a new batch continues from the current maximum | `1`, `2`, `3` |
| 2 | `LH_BATCH_ID` | INT | 5-digit batch number, one per pipeline run (10001, 10002, …) from `metadata.batch_log`, which maps it to the run id; also `execution_log.batch_id` | `10001` |
| 3 | `LH_SOURCE_ROW_NUM` | BIGINT | Row number inside the source file (1 = first data row) | `57` |
| 4 | `LH_SOURCE_SYSTEM` | STRING | System of record (`object_config.source_system`) | `SALESFORCE` |
| 5 | `LH_SOURCE_FILE_NAME` | STRING | Source feed (object) the row came from | `customers`, `products`, `orders` |
| 6 | `LH_SRC_CHANGE_DTS` | TIMESTAMP | When the record changed in the source: source `cdc_ts`, else `updated_at` (as a timestamp) | `2026-01-03 14:22:10` |
| 7 | `LH_DELETE_FLAG` | BOOLEAN | `false` by default; `true` when the source deleted the record (source `cdc_op = D`) | `false` |
| 8 | `LH_DELIVERY_MODE` | STRING | Delivery mode of the table: always `INCREMENTAL` | `INCREMENTAL` |
| 9 | `LH_SOURCE_FILE_PATH` | STRING | The delivery's archive path (= `execution_log.source_file`). Also how the load knows which files a table already holds | `archive/salesforce/2026/01/08/customers.csv` |
| 10 | `LH_LOAD_DATE` | DATE | Processing date (`run_date`; the date folder in `archive/`) | `2026-01-08` |
| 11 | `LH_LOADED_DTS` | TIMESTAMP | Current timestamp when the row was loaded into Stage | `2026-12-21 21:05:00` |

Other LH columns belong to later layers: bronze `LH_RECORD_HASH` and data-quality status; silver
SCD2 `LH_EFFECTIVE_FROM_DTS`, `LH_EFFECTIVE_TO_DTS`, `LH_IS_CURRENT`.

### Systems of record (`LH_SOURCE_SYSTEM`)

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

## Batch ids (`LH_BATCH_ID`)

- A run gets the next 5-digit number from `metadata.batch_log` (10001, 10002, …) **only when it has
  new records** to load. A run that finds no new files creates no batch id.
- The new rows are **appended** with that `LH_BATCH_ID`; rows of earlier batches are **never
  replaced**. Stage therefore keeps every batch, and `LH_ROW_ID` keeps counting up across batches.
- The same number is `execution_log.batch_id`; `batch_log` maps it to the run id.
- Numbers are never reused and the allocator fails rather than go past 99999.
- `reload_all = true` is the one exception: an explicit rebuild that replaces each table with every
  valid file in `raw/` under a new batch.

| Run | New files? | Batch | Stage |
|---|---|---|---|
| 1st | 65 files | 10001 | 66,241 rows, all `LH_BATCH_ID = 10001` |
| 2nd | none | – (none created) | unchanged |
| 3rd | 1 new customers file | 10002 | customers rows of 10001 kept + new rows with `LH_BATCH_ID = 10002` |

To restart numbering in dev (next load = 10001), run `notebooks/stage/90_reset_stage_batches.py`
with `confirm_reset = RESET`: it empties the stage tables (reloaded from landing), clears
`batch_log` and blanks old `execution_log.batch_id` values for STAGE.

```sql
SELECT LH_BATCH_ID, count(*) FROM retail_insights.stage_salesforce.customers GROUP BY LH_BATCH_ID ORDER BY 1;
SELECT * FROM retail_insights.metadata.batch_log ORDER BY batch_id;
```

## Stage schemas (one per system of record)

Catalog `retail_insights`; schema `stage_<system_of_record>`; table = object name. Tables from the
same system share a schema. The name comes from `object_config.stage_table`
(`stage_` + lower-case `source_system`).

| Schema | Tables | Delivery mode |
|---|---|---|
| `stage_salesforce` | customers | INCREMENTAL |
| `stage_salesforce_mc` | promotions | INCREMENTAL |
| `stage_sap_s4hana` | products | INCREMENTAL |
| `stage_sap_ariba` | suppliers | INCREMENTAL |
| `stage_workday` | stores | INCREMENTAL |
| `stage_oracle_xstore` | orders, order_items, returns | INCREMENTAL |
| `stage_adyen` | payments | INCREMENTAL |
| `stage_manhattan_wms` | inventory | INCREMENTAL |

## Delivery mode – INCREMENTAL only

Every source delivers **incremental** files into `raw/<source>/<object>/load_type=incremental/load_date=…/`;
there is no `load_type=full` folder (file check 6 sends one to `error/`). The first delivery – the
baseline, `load_date=2025-12-31` – holds every row; later deliveries hold only new / changed /
deleted rows (`cdc_op`, `cdc_ts`).

| Mode | Files accepted | Stage load | Bronze (later) |
|---|---|---|---|
| `INCREMENTAL` | `load_type=incremental` only | append under the run's batch | upsert by `primary_keys`, apply deletes (`LH_DELETE_FLAG`) |

- `object_config.delivery_mode` = `INCREMENTAL` for every table (aliases `CDC` / `DELTA`); every row
  carries `LH_DELIVERY_MODE = INCREMENTAL`. The FULL_SNAPSHOT mode was removed (ADR-019).

## Business columns (stage column standard)

The sources deliver keys, `created_at`, `updated_at` and – in incremental files – the CDC columns
`cdc_op` / `cdc_ts`. Every stage table applies one standard on load (source files are unchanged).
All stage names are UPPER CASE (`customer_id` → `CUSTOMER_ID`); source names are matched in any case:

| Source column | Stage column | Rule |
|---|---|---|
| `updated_at` | `LASTMODIFIEDDATE` | rename |
| `cdc_ts`, else `updated_at` | `SYSTEMMODIFIEDDATE` | new column, placed right before `LASTMODIFIEDDATE` |
| `cdc_op` | – | removed; `cdc_op = 'D'` → `LH_DELETE_FLAG = true` |
| `cdc_ts` | – | removed; feeds `SYSTEMMODIFIEDDATE` and `LH_SRC_CHANGE_DTS` |
| `object_config.excluded_columns` | – | removed, never loaded (customers: `loyalty_tier`, ADR-021) |

So `SYSTEMMODIFIEDDATE` is when the source system last touched the record (like Salesforce
`SystemModstamp`) and `LASTMODIFIEDDATE` is the record's own last-modified time (`LastModifiedDate`).
On baseline (full) rows, which have no `cdc_ts`, the two are equal.

| Table | Ids (PK first, then FKs) | Audit columns in stage |
|---|---|---|
| customers | customer_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| products | product_id, supplier_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| stores | store_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| suppliers | supplier_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| promotions | promotion_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| orders | order_id, customer_id, store_id, promotion_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| order_items | order_item_id, order_id, product_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| payments | payment_id, order_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| inventory | store_id + product_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |
| returns | return_id, order_id, order_item_id, product_id, customer_id | created_at, SYSTEMMODIFIEDDATE, LASTMODIFIEDDATE |

The standard lives in `framework/stage.py` (`STAGE_COLUMN_RENAMES`, `STAGE_DROPPED_COLUMNS`,
`SYSTEM_MODIFIED_*`). The setup notebook rebuilds any table whose layout no longer matches
(rename / drop is not additive) and the next load refills it.

## Stage behaviour

- One table per object: `retail_insights.stage_<system>.<object>` (`object_config.stage_table`).
- Keeps **every batch**: each run that has new files appends them under a new `LH_BATCH_ID`;
  earlier batches are never replaced. Bronze (Phase 4.6) reads the batches it has not yet processed.
- Column order: the 11 LH columns first, then business columns generated from the landing files
  (CSV header, first JSON line, Parquet schema) in source order, with the column standard above.
- Schema drift: a new source column is added with `ALTER TABLE ADD COLUMNS` at the end of the
  table, so the LH block always stays first; columns are never dropped.

## File checks before Stage (Phase 4.2)

`notebooks/stage/01_validate_landing_files.py` (and `02_load_stage` itself) use `framework/landing.py`:

1. **Discover** – per object the files `raw/<system>/<object>.*`; plus files that belong to no configured
   object (unknown name, dated name, sub-folder, unknown system folder).
2. **Check** – (1) name is `<object>.<ext>` for an object of that folder, (2) extension = configured format,
   (3) not empty. Every failed rule is reported.
3. **Route** – a bad file moves to `error/<system>/YYYY/MM/DD/` (processing date `run_date`); good files stay
   in `raw/` for the Stage load.
4. **Log** – one `metadata.error_log` row per failed rule (`FILE_VALIDATION`, `FILE_CHECK_<n>`,
   `source_file` = original path; `object_name = unrecognised` for files that match no object).
5. **S3** – `scripts/s3_volume_sync.py mirror` applies the same moves in S3 (commands also printed).

| Setting | Effect |
|---|---|
| `dry_run = true` (default) | Report only: nothing moved, nothing logged |
| `dry_run = false` | Move bad files, write error_log and notification_log |

Expected result on the generated data (5 bad files):

| Delivered file | Failed check |
|---|---|
| `raw/adyen/payment.csv` (2026-01-03) | 1 – not a configured object (singular name) |
| `raw/salesforce/customers_20260231.csv` (2026-01-02) | 1 – a date in the name |
| `raw/oracle_xstore/returns_20260105.json` (2026-01-04) | 1 – a date in the name |
| `raw/oracle_xstore/orders.csv` (2026-01-02) | 2 – csv, config expects parquet |
| `raw/workday/stores.csv` (2026-01-06) | 3 – empty file |

## Loading Stage (Phase 4.3)

`notebooks/stage/02_load_stage.py` uses `framework/stage_load.py`:

1. Runs the 4.2 file checks first (a bad file can never reach Stage).
2. **Pending files** = valid files the table does not hold yet (no rows with their `LH_SOURCE_FILE_PATH`), in
   `raw/` or – after a rebuild / reset – in `archive/` (catch-up). `through_load_date` replays history only up
   to a delivery date, so a rebuild can recreate one batch per original run. `reload_all = true` reloads everything.
3. Reads each file **as delivered** – CSV/JSON/Parquet, every business value cast to STRING
   (leading zeros, bad dates and odd values are kept exactly as sent).
4. Adds the 11 LH columns in front (all names UPPER CASE):

| Column | Value |
|---|---|
| `LH_ROW_ID` | 1, 2, 3 … across the run's files for the table (baseline file first) |
| `LH_BATCH_ID` | 5-digit batch number allocated for the run (`metadata.batch_log`: batch_id ↔ run_id) |
| `LH_SOURCE_ROW_NUM` | data row number inside the file |
| `LH_SOURCE_SYSTEM` | `object_config.source_system` |
| `LH_SOURCE_FILE_NAME` | object name (`customers`, …) |
| `LH_SRC_CHANGE_DTS` | first parseable of `change_ts_columns` (`cdc_ts`, then `updated_at`) |
| `LH_DELETE_FLAG` | `cdc_op = 'D'` (any case), otherwise false |
| `LH_DELIVERY_MODE` | the table's single mode (`object_config.delivery_mode`) |
| `LH_SOURCE_FILE_PATH` | the file's `raw/...` path (= `execution_log.source_file`) |
| `LH_LOAD_DATE` | `load_date` folder of the file |
| `LH_LOADED_DTS` | `current_timestamp()` |

5. New files are **appended** under the run's batch id; earlier batches stay. An empty stage
   table (new or rebuilt) is loaded from every valid file. `reload_all` rebuilds explicitly.
6. One `execution_log` row per file: `rows_inserted`, `rows_deleted` (= rows the source flagged
   deleted), `watermark_after` (INCREMENTAL only). `object_state` advances; watermarks never go back.
7. A file that fails after retries stops that object's later files (no out-of-order deliveries);
   other objects carry on and the notebook fails at the end.

Result on the generated data (65 files, 66,241 rows, 43 deletes):

| Table | Files | Rows | Flagged deleted |
|---|---|---|---|
| stage_sap_ariba.suppliers | 3 | 43 | 0 |
| stage_workday.stores | 3 | 27 | 0 |
| stage_salesforce_mc.promotions | 3 | 26 | 0 |
| stage_sap_s4hana.products | 8 | 337 | 2 |
| stage_salesforce.customers | 8 | 2,171 | 3 |
| stage_oracle_xstore.orders | 8 | 12,621 | 9 |
| stage_oracle_xstore.order_items | 8 | 28,107 | 20 |
| stage_adyen.payments | 8 | 12,373 | 9 |
| stage_oracle_xstore.returns | 8 | 1,345 | 0 |
| stage_manhattan_wms.inventory | 8 | 9,191 | 0 |

## Daily deliveries, archive and recovery (Phase 4.4)

**Life of a file**

```
S3 raw/<system>/<object>.<ext> ──sync push──► volume raw/ ──file checks──► bad  ─► error/<system>/YYYY/MM/DD/
                                                                 └─────► good ─► stage load ─► SUCCEEDED ─► archive/<system>/YYYY/MM/DD/
                                                                                            └► FAILED    ─► stays in raw/, retried next run
volume archive/ + error/ ──sync mirror──► same moves in S3
```

1. **New delivery** – the source drops files into `s3://…/raw/<system>/` (simulation:
   `python -m data_generator.delivery --day N`, unzip in CloudShell, `aws s3 cp raw s3://<bucket>/raw --recursive`).
2. **Sync** – CloudShell `python3 s3_volume_sync.py sync` copies them into the volume (no zip upload).
3. **Load** – `02_load_stage` loads every file in `raw/` under the next batch id; tables without new files are
   skipped. Earlier batches are untouched; `LH_ROW_ID` continues.
4. **Archive** – each loaded file moves to `archive/<system>/YYYY/MM/DD/` (processing date); that path is its
   identity (`LH_SOURCE_FILE_PATH`, `execution_log.source_file`). `s3_volume_sync.py mirror` repeats the move in S3.
5. **Rerun** – nothing new in `raw/` → every table SKIPPED, no batch id, nothing moved.
6. **Failure** – a file that cannot be read is retried (`max_retries`, exponential backoff), then logged
   (`error_log` WARNING per attempt + CRITICAL, `notification_log`); the file **stays in `raw/`**, the object's
   later files wait, other objects carry on. A run that loads nothing releases its batch id.
7. **Recovery** – fix or re-deliver the file and run `02_load_stage` again: it loads under the next batch id.
8. **Rebuild** – an empty table (or `reload_all = true`) is rebuilt from `archive/`; `through_load_date`
   replays history in its original batches.

`notebooks/stage/03_recovery_drill.py` rehearses steps 6–7 (`mode = break`, load, `mode = restore`, load).
See [s3-volume-sync.md](s3-volume-sync.md) for the sync script and the external-location design.

## Setup

1. `notebooks/stage/00_setup_stage_layer.py`, then `sql/validation/phase4_1_stage_design_checks.sql`.
2. `notebooks/stage/01_validate_landing_files.py`, then `sql/validation/phase4_2_file_validation_checks.sql`.
3. `notebooks/stage/02_load_stage.py`, then `sql/validation/phase4_3_stage_load_checks.sql`.
4. New delivery: S3 `raw/<system>/` → `s3_volume_sync.py sync` → `02_load_stage.py` → `s3_volume_sync.py mirror`, then `sql/validation/phase4_4_archive_recovery_checks.sql`.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `ImportError: cannot import name ...` right after a Git pull | Python kept the previous version of `retail_insights` in memory | Notebooks now clear cached `retail_insights` modules before importing; on older copies use **Run → Restart Python** |
| Git folder shows notebooks as changed after running them | Databricks adds the serverless `environment_version` header | Header is committed in every notebook; discard any remaining change |
| `No customers.csv files under .../raw/salesforce or .../archive/salesforce` | Landing files not in the volume | Run `python3 s3_volume_sync.py sync` in CloudShell |

