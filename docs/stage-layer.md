# 🟣 Stage layer

> **Purpose:** the first table copy of every delivery – LH lineage columns + business columns exactly as delivered,
> appended under a 5-digit batch. Next: [bronze](bronze-layer.md) · Overview: [architecture](architecture.md)

```mermaid
flowchart LR
    R["📁 volume raw/&lt;system&gt;/<br/>&lt;object&gt;_&lt;YYYYMMDD&gt;.&lt;ext&gt;"] --> H{"0 · header checks"}
    H -- fail --> E["error/ + execution_error"]
    H -- pass --> L["1-2 · get_increment_stage<br/>delta column (epoch ms) &gt; watermark"]
    L --> T[("stage_&lt;system&gt;.&lt;object&gt;<br/>append · LH_BATCH_ID")]
    L --> A["3 · archive/&lt;system&gt;/YYYY/MM/DD/"]
    A --> RC["4 · reconcile<br/>source ⇄ stage"]
    RC --> DQ["5 · column / row / table rules"]
    DQ --> M[("🟢 dq_results · dq_logs<br/>object_state · batch_log")]
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    class R,A vol
    class H,L,T,RC stage
    class DQ,M meta
    class E bad
```

| At a glance | |
|---|---|
| Tables | 10, in 8 schemas `stage_<system>` |
| Load | append-only, every delivered version kept |
| Watermark | max delta column (`SYSTEMMODIFIEDDATE` / `LASTMODIFIEDDATE`) in epoch ms – `object_state` layer STAGE |
| Function | `get_increment_stage` (`src/retail_insights/macros/stage.py`) |
| Job | `stage_load` every hour at :05 – see [lakeflow-jobs.md](lakeflow-jobs.md) |

---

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
| 4.5 | Stage validation, docs, PR | Done |
| 4.4c | Delta column watermark: `LASTMODIFIEDDATE` > `watermark` (epoch ms) | Done |
| 4.4d | One notebook per table: read → `get_increment_stage` (delta column > watermark) → archive; no S3 in Stage | Done |
| 4.6+ | Stage → Bronze | Done – see [bronze-layer.md](bronze-layer.md) |

## One notebook per table

No notebook or Python code creates or changes a table: every DDL is a plain SQL script run once by hand.

```
notebooks/stage/<schema>/<table>.py     10 notebooks, e.g. stage_salesforce/customers.py
src/retail_insights/macros/stage.py     get_increment_stage, archive_path, archive_file (reusable)
sql/stage/<schema>/<table>.sql          table DDL - run each file once by hand in the SQL Editor
```

Every table notebook does three steps:

| Step | Code | What happens |
|---|---|---|
| 1. Read | `df = spark.read...(source_path)` | each waiting `raw/<system>/<table>_<YYYYMMDD>.<ext>`, oldest first; no file → notebook exits |
| 2. Load | `get_increment_stage(spark, df, object_name, target_table, delta_column, ...)` | see below |
| 3. Archive | `archive_file(cfg, SOURCE_PATH, archive_rel)` | file → `archive/<system>/YYYY/MM/DD/` (= `LH_SOURCE_FILE_PATH`) |

`get_increment_stage`:

1. **Watermark** = `object_state.watermark`, epoch milliseconds (0 when the stage table is empty).
2. **Stage rows** = source columns UPPER CASE (`updated_at` → `LASTMODIFIEDDATE`, `SYSTEMMODIFIEDDATE`, excluded
   columns dropped) + the 11 LH columns.
3. **Filter** = `WHERE unix_millis(LASTMODIFIEDDATE) > watermark`.
4. **Insert** = `writeTo(target).append()` under a 5-digit batch id (allocated only when there are new rows).
5. **Update** = `object_state.watermark` = max delta column loaded (ms); one `execution_log` row
   (`rows_read`, `rows_inserted`, `rows_filtered`, `watermark_epoch_before/after`).

Each notebook runs on its own; a run of one table gets its own run id and batch. (A Workflows job can later run
all 10 notebooks as tasks with one run id, so they share one batch.)

## LH columns in Stage

The eleven LH columns are always the **first** columns of every stage table, followed by the
business columns as delivered. **Every stage column name is UPPER CASE** (LH and business columns).

| # | Column | Type | Value | Example |
|---|---|---|---|---|
| 1 | `LH_ROW_ID` | BIGINT | Record sequence 1, 2, 3 … unique within the table; a new batch continues from the current maximum | `1`, `2`, `3` |
| 2 | `LH_BATCH_ID` | INT | 5-digit batch number, one per pipeline run (10001, 10002, …) from `metadata.batch_log`, which maps it to the run id; also `dq_results.batch_id` / `dq_logs.batch_id` | `10001` |
| 3 | `LH_SOURCE_ROW_NUM` | BIGINT | Row number inside the source file (1 = first data row) | `57` |
| 4 | `LH_SOURCE_SYSTEM` | STRING | System of record (`object_config.source_system`) | `SALESFORCE` |
| 5 | `LH_SOURCE_FILE_NAME` | STRING | Source feed (object) the row came from | `customers`, `products`, `orders` |
| 6 | `LH_SRC_CHANGE_DTS` | TIMESTAMP | When the record changed in the source: source `cdc_ts`, else `updated_at` (as a timestamp) | `2026-01-03 14:22:10` |
| 7 | `LH_DELETE_FLAG` | BOOLEAN | true when the source deleted the record: business `IS_DELETED = true` (older files: `cdc_op = D`) | `false` |
| 8 | `LH_DELIVERY_MODE` | STRING | Delivery mode of the table: always `INCREMENTAL` | `INCREMENTAL` |
| 9 | `LH_SOURCE_FILE_PATH` | STRING | The delivery's archive path (= `dq_results.source_file`). Also how the load knows which files a table already holds | `archive/salesforce/2026/01/08/customers.csv` |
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
- `batch_log` maps the number to the run id.
- Numbers are never reused and the allocator fails rather than go past 99999.
- To rebuild a table: empty it (`TRUNCATE TABLE`), copy its archived files back to `raw/` and run its notebook –
  an empty table starts from watermark 0.

| Run | New files? | Batch | Stage |
|---|---|---|---|
| 1st | 65 files | 10001 | 66,241 rows, all `LH_BATCH_ID = 10001` |
| 2nd | none | – (none created) | unchanged |
| 3rd | 1 new customers file | 10002 | customers rows of 10001 kept + new rows with `LH_BATCH_ID = 10002` |

Batch numbers are never reused. To restart numbering in dev, empty the stage tables and `metadata.batch_log`
in the SQL Editor (see the rebuild note above) (use `through_load_date` to replay
history in its original batches).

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
| `INCREMENTAL` | every delivery | append under the run's batch | MERGE by business key, soft deletes (`LH_DELETE_FLAG`) – see [bronze-layer.md](bronze-layer.md) |

- `object_config.delivery_mode` = `INCREMENTAL` for every table (aliases `CDC` / `DELTA`); every row
  carries `LH_DELIVERY_MODE = INCREMENTAL`. The FULL_SNAPSHOT mode was removed (ADR-019).

## Business columns (stage column standard)

**Since ADR-026 the source files are delivered in this standard already**: a file's columns are exactly the stage
table's business columns (same names, same order, no LH columns), so Stage maps them 1:1 and only adds the LH
columns. The table below is how older files (`<object>.<ext>`, lower case with `cdc_op` / `cdc_ts`) are still mapped
when they are read again from `archive/`. All stage names are UPPER CASE; source names are matched in any case:

| Source column | Stage column | Rule |
|---|---|---|
| `updated_at` | `LASTMODIFIEDDATE` | rename |
| `cdc_ts`, else `updated_at` | `SYSTEMMODIFIEDDATE` | new column, placed right before `LASTMODIFIEDDATE` |
| `IS_DELETED` | `IS_DELETED` | as delivered (`true` = deleted in the source), placed right before `SYSTEMMODIFIEDDATE`; files without it: `true` when `cdc_op = 'D'`, else `false` |
| `cdc_op` | – | removed; `cdc_op = 'D'` → `IS_DELETED = true`, `LH_DELETE_FLAG = true` (older files only) |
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
- Schema drift: a new source column stops the load with a message; add it to the table's DDL script and run
  `ALTER TABLE ... ADD COLUMNS` yourself (no DDL runs from code). The LH block always stays first.

## File checks before Stage (Phase 4.2)

*Phase 4.2 history – the per-table notebooks no longer run these file checks; a table notebook reads only its own
`<table>.<ext>` file, so a misnamed or wrong-format file is simply not picked up. The checks remain in
`framework/landing.py`:*

1. **Discover** – per object the files `raw/<system>/<object>.*`; plus files that belong to no configured
   object (unknown name, dated name, sub-folder, unknown system folder).
2. **Check** – (1) name is `<object>.<ext>` for an object of that folder, (2) extension = configured format,
   (3) not empty. Every failed rule is reported.
3. **Route** – a bad file moves to `error/<system>/YYYY/MM/DD/` (processing date `run_date`); good files stay
   in `raw/` for the Stage load.
4. **Log** – one `metadata.execution_error` row per failed rule (`FILE_VALIDATION`, `FILE_CHECK_<n>`,
   `source_file` = original path; `object_name = unrecognised` for files that match no object).
5. **S3** – the last task of `stage_load` (`sync_s3_archive`) applies the same moves in S3; `put_delivery_s3`
   repeats the sync first as a safety net.

| Setting | Effect |
|---|---|
| `dry_run = true` (default) | Report only: nothing moved, nothing logged |
| `dry_run = false` | Move bad files, write execution_error and error_notification |

Expected result on the generated data (5 bad files):

| Delivered file | Failed check |
|---|---|
| `raw/adyen/payment.csv` (2026-01-03) | 1 – not a configured object (singular name) |
| `raw/salesforce/customers_20260231.csv` (2026-01-02) | 1 – a date in the name |
| `raw/oracle_xstore/returns_20260105.json` (2026-01-04) | 1 – a date in the name |
| `raw/oracle_xstore/orders.csv` (2026-01-02) | 2 – csv, config expects parquet |
| `raw/workday/stores.csv` (2026-01-06) | 3 – empty file |

## Loading Stage (Phase 4.3)

Every model (macro step 3) uses `framework/stage_load.py` – DataFrames end to end:

1. Runs the 4.2 file checks first (a bad file can never reach Stage).
2. **Pending files** = valid files the table does not hold yet (no rows with their `LH_SOURCE_FILE_PATH`), in
   `raw/` or – after a rebuild / reset – in `archive/` (catch-up). `through_load_date` replays history only up
   to a delivery date, so a rebuild can recreate one batch per original run. *(Phase 4.3 history – today's flow is the
per-table notebook above.)*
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
| `LH_DELETE_FLAG` | `IS_DELETED` is true (or `cdc_op = 'D'` in older files), otherwise false |
| `LH_DELIVERY_MODE` | the table's single mode (`object_config.delivery_mode`) |
| `LH_SOURCE_FILE_PATH` | the file's archive path |
| `LH_LOAD_DATE` | `load_date` folder of the file |
| `LH_LOADED_DTS` | `current_timestamp()` |

5. **Delta column filter** (see the next section): only rows with
   `epoch ms(LASTMODIFIEDDATE) > object_state.watermark` are kept.
6. New rows are **appended** under the run's batch id; earlier batches stay. An empty stage
   table (new or rebuilt) is loaded from every valid file. `reload_all` rebuilds explicitly.
7. One `execution_log` row per file (status, start / end, `rows_inserted`, `rows_deleted` = rows the source flagged
   deleted). `object_state.watermark` is set to the new value; the file's rows read / new / in stage are in
   `dq_results` (`source_to_stage`).
8. A file that fails after retries stops that object's later files (no out-of-order deliveries);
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

## Delta column watermark (incremental rows)

Every stage table is incremental on two levels:

1. **Files** – only files still waiting in `raw/` are read (loaded files move to `archive/`).
2. **Rows** – from those files only rows newer than the table's watermark are loaded:

```sql
SELECT * FROM <file as stage layout>
WHERE unix_millis(try_cast(<delta column> AS TIMESTAMP)) > <object_state.watermark>
--    <delta column> = object_config.delta_column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (per table)
```

| Setting | Where | Value |
|---|---|---|
| Delta column | `object_config.delta_column` | `SYSTEMMODIFIEDDATE` (when the source system changed the row) or `LASTMODIFIEDDATE` (when the record was last modified), chosen per table (customers: SYSTEMMODIFIEDDATE; the other 9: LASTMODIFIEDDATE). The stage notebook reads it; nothing is hard-coded |
| Watermark | `object_state.watermark` | epoch **milliseconds** (UTC) of the max delta column loaded, e.g. `1798388994000`; read it with `timestamp_millis(watermark)` |
| Watermark's delta column | `object_state.delta_column` | the delta column the watermark came from |
| Per file | `dq_results` (`source_to_stage`: source rows newer than the watermark vs stage rows) | rows loaded per file |

Rules:

* The watermark moves after **each file** (files are loaded in delivery order), so several days in one run work.
* `>` not `>=`: a row whose delta column equals the watermark was already loaded.
* Empty delta column → the row is kept (it cannot be compared).
* Empty or rebuilt table (`reload_all`, layout change) → watermark starts at **0**, so the archive replays fully.
* No watermark yet (`watermark` NULL) → the stage table's own max delta column.
* `object_config.delta_column` must be `SYSTEMMODIFIEDDATE` or `LASTMODIFIEDDATE`; anything else stops the load.
* A file whose rows are all at or below the watermark (e.g. the same day delivered twice) loads **0 rows**:
  it is archived and logged (`rows_inserted = 0`) but does not create a batch.

### Changing the delta column of a table

`SYSTEMMODIFIEDDATE` is never later than `LASTMODIFIEDDATE`, so a watermark taken from one column cannot be compared
with the other: rows could be skipped. When `object_config.delta_column` no longer matches
`object_state.delta_column`, the load **stops** before reading any rows and prints the reset to run:

```sql
-- 1. choose the new delta column (also change it in sql/metadata/02_seed_object_config.sql)
UPDATE retail_insights.metadata.object_config SET delta_column = 'SYSTEMMODIFIEDDATE', updated_at = current_timestamp()
WHERE object_name = 'CUSTOMERS';
-- 2. take the watermark from that column, from what the stage table already holds
UPDATE retail_insights.metadata.object_state s
SET delta_column     = 'SYSTEMMODIFIEDDATE',
    watermark        = (SELECT max(unix_millis(try_cast(SYSTEMMODIFIEDDATE AS TIMESTAMP)))
                             FROM retail_insights.stage_salesforce.customers)
WHERE s.layer = 'STAGE'
  AND s.object_id = (SELECT object_id FROM retail_insights.metadata.object_config WHERE object_name = 'CUSTOMERS');
-- 3. re-run the table's task (Repair run)
```

Check:

```sql
SELECT c.object_name, c.delta_column AS config_delta_column, s.delta_column AS state_delta_column, s.watermark,
       timestamp_millis(s.watermark) AS watermark_as_ts
FROM retail_insights.metadata.object_config c JOIN retail_insights.metadata.object_state s USING (object_id)
WHERE s.layer = 'STAGE'
ORDER BY c.object_id;

SELECT object_name, run_id, status, start_ts, end_ts, rows_inserted, rows_deleted
FROM retail_insights.metadata.execution_log
WHERE layer = 'STAGE' ORDER BY start_ts DESC;

-- per file: what the source had vs what stage holds
SELECT object_name, source_file, batch_id, status, expected_value, actual_value
FROM retail_insights.metadata.dq_results WHERE rule_type = 'source_to_stage' ORDER BY checked_at DESC;
```

## Last execution status and RELOAD

After each run the stage notebook writes `last_run_id` and `last_execution_status` on the object's STAGE row in `object_config`:

| Status | Meaning |
|---|---|
| `SUCCESS` | loaded (or nothing new) and every ERROR data-quality rule passed |
| `FAILED` | the load crashed (e.g. a delta-column mismatch, a Spark error) – `execution_error` RUNTIME |
| `ERROR` | rows loaded, but an ERROR data-quality rule failed or a file was rejected – `execution_error` DATA_QUALITY / FILE_VALIDATION |
| `RELOAD` | set by hand; the next run reloads the table |

**Reload a stage table**

```sql
UPDATE retail_insights.metadata.object_config SET last_execution_status = 'RELOAD' WHERE object_name = 'STORES';
```

The next run (job or notebook) empties the stage table (`TRUNCATE`), sets `object_state.watermark = 0`,
loads every archived file of the object in delivery order (older undated files first, then by the date in the
name) and then any waiting files, all under the run's batch id. Files stay in `archive/`; `LH_SOURCE_FILE_PATH` is
the same as before. The status then becomes SUCCESS, FAILED or ERROR. Data-quality rules run on the reloaded rows,
so known baseline issues (e.g. the deliberate duplicates in customers and orders) end the reload as ERROR.

## Daily deliveries, archive and recovery (Phase 4.4)

**Life of a file**

```
put_delivery_s3 ──► S3 raw/ + volume raw/<system>/<object>_<YYYYMMDD>.<ext> ──file checks──► bad  ─► error/<system>/YYYY/MM/DD/
                                                                 └─────► good ─► stage load ─► SUCCEEDED ─► archive/<system>/YYYY/MM/DD/
                                                                                            └► FAILED    ─► stays in raw/, retried next run
volume archive/ + error/ ──sync_s3_archive (last stage_load task)──► same moves in S3
```

1. **New delivery** – the source drops files into `s3://…/raw/<system>/`; the simulation
   (`notebooks/landing/put_delivery_s3`) writes the same files into the volume `raw/<system>/` too.
2. **Input** – the models read only the volume `raw/` (no copy from S3).
3. **Load** – each table notebook loads its file's new rows under a batch id; tables without a new file are
   skipped. Earlier batches are untouched; `LH_ROW_ID` continues.
4. **Archive** – each loaded file moves to `archive/<system>/YYYY/MM/DD/` (processing date); that path is its
   identity (`LH_SOURCE_FILE_PATH`). `sync_s3_archive` makes the same move in S3 at the end of the job.
5. **Rerun** – nothing new in `raw/` → every table SKIPPED, no batch id, nothing moved.
6. **Failure** – a file that fails a HEADER rule moves to `error/`; a load error fails the task (no retries) and is
   logged (`execution_error`, `error_notification`). Either way the table's later files wait in `raw/`, tasks that
   depend on it show "Upstream failed", and independent tables carry on. A run that loads nothing uses no batch id.
7. **Recovery** – fix or re-deliver the file, then Repair run: it loads under the next batch id.
8. **Rebuild** – `object_config.last_execution_status = 'RELOAD'`: the next run empties the stage table, sets the
   watermark to 0 and reloads every archived file in delivery order (see "Last execution status and RELOAD").

See [s3-volume-sync.md](s3-volume-sync.md) for how S3 and the volume stay in step and the external-location design.

## Setup

1. One-time, in the SQL Editor: `sql/metadata/01_*.sql`, `02_*.sql`, then each `sql/stage/<schema>/<table>.sql`.
2. New delivery: `put_delivery_s3` → the table notebooks in `notebooks/stage/<schema>/`; check `metadata.object_state` and `metadata.batch_log`.

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `ImportError: cannot import name ...` right after a Git pull | Python kept the previous version of `retail_insights` in memory | Notebooks now clear cached `retail_insights` modules before importing; on older copies use **Run → Restart Python** |
| Git folder shows notebooks as changed after running them | Databricks adds the serverless `environment_version` header | Header is committed in every notebook; discard any remaining change |
| `delta column X is not a column of ...` | `object_config.delta_column` names a column the stage table does not have | Use the stage name (UPPER CASE, e.g. `LASTMODIFIEDDATE`) in `02_seed_object_config.sql` |
| A delivery loads 0 rows (`rows_filtered` = file rows) | Every row's `LASTMODIFIEDDATE` is at or below the watermark (re-delivered day) | Expected – those rows are already in stage |
| `No customers.csv files under .../raw/salesforce or .../archive/salesforce` | Landing files not in the volume | Deliver with `notebooks/landing/put_delivery_s3` (writes S3 and the volume) |
| `Not delivered - files of an earlier delivery are still waiting in raw/` | The previous day is not loaded yet | Run the stage notebooks first, or `overwrite = true` |
| `retail_insights.stage_x.y does not exist - run its DDL script once in the SQL Editor` | Stage table not created yet | Run `sql/stage/stage_x/y.sql` in the SQL Editor |
| `New source column(s) [...] are not in ...` | The source sent a column the stage table does not have | Add it to the table's DDL script and run the `ALTER TABLE ... ADD COLUMNS` from the message |
| `'x' is not an active object in ...object_config` | `OBJECT_NAME` in the notebook does not match `object_config.object_name`, or the object is inactive | Fix the name in the notebook or the seed |

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
