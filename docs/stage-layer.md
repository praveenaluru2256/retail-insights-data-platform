# Stage Layer

`landing` (files) ─► **`stage_<system>`** (Delta, latest run) ─► `bronze` ─► `silver` ─► `gold`

Stage is the first table copy of what the source delivered: a fixed set of LH (lineage /
housekeeping) columns **first**, then the business columns **exactly as delivered** (all
`STRING`, source column order). No typing, cleansing or de-duplication happens here.

## Phase 4 tracker

| Sub-phase | Scope | Status |
|---|---|---|
| 4.1 | Stage design: schema, `object_config` upgrade, LH columns, stage tables | Done |
| 4.2 | File discovery + 9 file checks, bad files → `error/` | Done |
| 4.3 | Landing → Stage load for every delivery mode | Done |
| 4.4 | Daily deliveries, archive, reruns, retries, recovery | Done |
| 4.5 | Stage validation, docs, PR | Planned |
| 4.6+ | Stage → Bronze | Planned |

## LH columns in Stage

The twelve LH columns are always the **first** columns of every stage table, followed by the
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
| 8 | `LH_DELIVERY_MODE` | STRING | The table's single delivery mode: `FULL_SNAPSHOT` or `INCREMENTAL` | `INCREMENTAL` |
| 9 | `LH_SOURCE_FILE_PATH` | STRING | Exact landing file the row came from, as its `raw/...` path (= `execution_log.source_file`; unchanged after the file is archived). Also how the load knows which files a table already holds | `raw/retail_pos/customers/load_type=incremental/load_date=2026-01-08/customers_20260108.csv` |
| 10 | `LH_LOAD_DATE` | DATE | Delivery date of the file (`load_date` folder) | `2026-01-08` |
| 11 | `LH_LOAD_TYPE` | STRING | Load type of the file: `FULL` or `INCREMENTAL` (an INCREMENTAL table starts with one FULL file; bronze uses it for delete detection) | `INCREMENTAL` |
| 12 | `LH_LOADED_DTS` | TIMESTAMP | Current timestamp when the row was loaded into Stage | `2026-12-21 21:05:00` |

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

## Delivery modes – one per table

| Mode | Source sends | Files accepted | Stage load | Bronze (later) |
|---|---|---|---|---|
| `INCREMENTAL` | an initial full baseline, then only new / changed / deleted rows (CDC) | `load_type=full` (baseline) and `load_type=incremental` | append under the run's batch | upsert by `primary_keys`, apply deletes |
| `FULL_SNAPSHOT` | the complete data set on every delivery | `load_type=full` only (file check 9 rejects anything else) | append under the run's batch; the latest snapshot = the highest `LH_BATCH_ID` | replace; keys missing from the snapshot = deletes |

- `object_config.delivery_mode` holds the mode; every row of the table carries the same
  `LH_DELIVERY_MODE` (the baseline file of an INCREMENTAL table is INCREMENTAL too).
- Aliases: `CDC` / `DELTA` → `INCREMENTAL`; `FULL` / `SNAPSHOT` → `FULL_SNAPSHOT`.
- All 10 sources send CDC feeds today, so all tables are `INCREMENTAL`. Switching a table to
  `FULL_SNAPSHOT` is a config change (plus the source sending complete extracts).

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
- Column order: the 12 LH columns first, then business columns generated from the landing files
  (CSV header, first JSON line, Parquet schema) in source order, with the column standard above.
- Schema drift: a new source column is added with `ALTER TABLE ADD COLUMNS` at the end of the
  table, so the LH block always stays first; columns are never dropped.

## File checks before Stage (Phase 4.2)

`notebooks/stage/01_validate_landing_files.py` uses `framework/landing.py`:

1. **Discover** – every file under `raw/retail_pos/<object>/`, ordered by `load_date`, then
   `full` before `incremental`, so deliveries are processed in the order they happened.
2. **Check** – the 9 rules from [architecture.md](architecture.md#2-aws-s3-design). Every failed
   rule is reported, not just the first, so one fix-up covers them all.
3. **Route** – a bad file moves to `error/<same sub-path>`; good files stay in `raw/` for the
   Stage load. `archive/` holds files after a successful load (Phase 4.4).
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
2. **Pending files** = valid files the table does not hold yet (no rows with their `LH_SOURCE_FILE_PATH`), in
   `raw/` or – after a rebuild / reset – in `archive/` (catch-up). `through_load_date` replays history only up
   to a delivery date, so a rebuild can recreate one batch per original run. `reload_all = true` reloads everything.
3. Reads each file **as delivered** – CSV/JSON/Parquet, every business value cast to STRING
   (leading zeros, bad dates and odd values are kept exactly as sent).
4. Adds the 12 LH columns in front (all names UPPER CASE):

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
| `LH_LOAD_TYPE` | `load_type` folder of the file, upper case (`FULL` / `INCREMENTAL`) |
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
S3 / volume raw/ ──file checks──► bad  ─► error/<sub-path>         (4.2, error_log FILE_VALIDATION)
                          └─────► good ─► stage load ─► SUCCEEDED ─► archive/<sub-path>
                                                     └► FAILED    ─► stays in raw/, retried next run
```

1. **New delivery** – `python -m data_generator.delivery --day N` builds one day's files
   (`retail_pos_delivery_YYYYMMDD.zip`, consistent with the history: same seed, days 1..N-1 reproduced
   byte for byte). Upload it to S3 (CloudShell: `unzip` into the bucket layout) and to the volume's
   `_uploads/`, then run `notebooks/landing/01_extract_landing_zip.py` with that `zip_path`.
2. **Load** – `02_load_stage` loads only the new files, under the next batch id; tables without new
   files are skipped. Earlier batches are untouched; `LH_ROW_ID` continues.
3. **Archive** – after the load every loaded file moves `raw/` → `archive/` (same sub-path) and the
   matching `aws s3 mv` commands are printed for CloudShell. `execution_log.source_file` keeps the
   `raw/...` path, so an archived file is still recognised as loaded. The extract notebook skips files
   that are already archived, so re-extracting a zip never re-delivers them.
4. **Rerun** – nothing new in `raw/` → every table SKIPPED, no batch id, nothing moved.
5. **Failure** – a file that cannot be read is retried (`max_retries`, exponential backoff), then
   logged (`error_log` WARNING per attempt + CRITICAL, `notification_log`), `object_state` records the
   failure, and the object's later files wait. The file **stays in `raw/`**; other objects carry on.
   If a run loads nothing at all, its batch id is released so numbering stays gap-free.
6. **Recovery** – fix or re-deliver the file in `raw/` and run `02_load_stage` again: only that file is
   pending; it loads under the next batch id and is archived.
7. **Rebuild** – an empty table (or `reload_all = true`) is rebuilt from `raw/` + `archive/`.

`notebooks/stage/03_recovery_drill.py` rehearses steps 5–6 (`mode = break`, load, `mode = restore`, load).

## Setup

1. `notebooks/stage/00_setup_stage_layer.py`, then `sql/validation/phase4_1_stage_design_checks.sql`.
2. `notebooks/stage/01_validate_landing_files.py`, then `sql/validation/phase4_2_file_validation_checks.sql`.
3. `notebooks/stage/02_load_stage.py`, then `sql/validation/phase4_3_stage_load_checks.sql`.
4. New delivery: `01_extract_landing_zip.py` → `02_load_stage.py`, then `sql/validation/phase4_4_archive_recovery_checks.sql`.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `ImportError: cannot import name ...` right after a Git pull | Python kept the previous version of `retail_insights` in memory | Notebooks now clear cached `retail_insights` modules before importing; on older copies use **Run → Restart Python** |
| Git folder shows notebooks as changed after running them | Databricks adds the serverless `environment_version` header | Header is committed in every notebook; discard any remaining change |
| `No csv files found under .../raw/retail_pos/<object>` | Landing files not in the volume | Re-run `notebooks/landing/01_extract_landing_zip` |

