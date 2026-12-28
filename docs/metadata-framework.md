# 🟢 Metadata framework

> **Purpose:** one set of reusable functions processes every table, driven by rows in `retail_insights.metadata`.

```mermaid
erDiagram
    object_config ||--o{ object_state : "object_id + layer"
    object_config ||--o{ execution_log : "object_id"
    execution_log ||--o{ execution_error : "execution_id"
    execution_log ||--o{ error_notification : "run_id"
    object_config ||--o{ dq_rules : "target table"
    dq_rules ||--o{ dq_results : "rule_id"
    batch_log ||--o{ dq_logs : "batch_id"
    object_config ||--o{ silver_quarantine : "object_name"
    object_config {
        int object_id PK
        string layer PK
        string object_name
        string source_system
        string target_table
        string business_key
        string delta_column
        string last_execution_status
    }
    object_state {
        int object_id FK
        string layer
        bigint watermark
        string delta_column
    }
    batch_log {
        int batch_id PK
        string run_id
    }
    dq_rules {
        string rule_id PK
        string severity
        boolean is_active
    }
    dq_results {
        string rule_id FK
        int batch_id
        string status
    }
```

| Layer row | `DELTA_COLUMN` | Watermark means |
|---|---|---|
| STAGE | `SYSTEMMODIFIEDDATE` / `LASTMODIFIEDDATE` | epoch ms of the newest source change loaded |
| BRONZE | `LH_LOADED_DTS` | epoch ms of the stage load time of the last stage batch merged |
| SILVER | `_commit_version` | last bronze Delta commit read (Change Data Feed) |
| GOLD | `LH_BATCH_ID` | last silver batch read |

---

A metadata-driven framework: **one set of reusable PySpark functions processes every table**,
driven by rows in `retail_insights.metadata`. Adding a new source object means inserting a row
in `object_config`, not writing a new pipeline.


## UPPER CASE metadata

Every table in `retail_insights.metadata` has **UPPER CASE column names** (`OBJECT_NAME`, `WATERMARK`, `RULE_ID`, ...)
and stores **names and codes in UPPER CASE**: object names (`PAYMENTS`), table names
(`RETAIL_INSIGHTS.STAGE_ADYEN.PAYMENTS`), rule ids and types (`PAYMENTS.NOT_NULL.PAYMENT_ID`, `NOT_NULL`), task keys,
error codes, layers, statuses and severities.

File paths (`RAW/ADYEN`, archive paths, S3 keys), emails, messages, descriptions, reasons and samples are stored in
UPPER CASE too; the code reads paths back in lower case, because S3 and the volume are case-sensitive.
Kept as they are: `dq_rules.EXPRESSION` and `ACCEPTED_VALUES` (compared with the data and with file names, e.g. the
regex `^payments(_[0-9]{8})?[.]csv$`) and `silver_quarantine.RECORD` (exact copy of the rejected source row).
Table and constraint names are always lower case (Unity Catalog stores them that way).

The code keeps lower case names for notebooks, files and tables and converts at the metadata boundary
(`src/retail_insights/framework/naming.py`: `up()` on write and lookup, `lower_keys()` on read, `upper_names()` for
DataFrames appended to a metadata table). Lookups compare `upper(...)`, so a query by hand works with
`WHERE OBJECT_NAME = 'PAYMENTS'`.

An existing workspace is upgraded once with `sql/metadata/upgrade/2026_12_28_upper_case_1_backup.sql`, then
`01_create_metadata_tables.sql`, then `upgrade/2026_12_28_upper_case_2_restore.sql` (row counts checked, backups
dropped at the end), then `upgrade/2026_12_28_upper_case_3_text.sql` (paths, messages and other text).
A new workspace only runs `01` and `02`.

## Which NULLs are expected

Profile of every metadata column (2026-12-28) after the fixes below. Every NULL that is left is by design:

| Column | NULL when | Why |
|---|---|---|
| `batch_log.JOB_ID`, `TASK_KEY` | interactive run (`RUN_ID` = `manual-…`) | no job; job runs carry both |
| `dq_logs.BATCH_ID`, `dq_results.BATCH_ID` | nothing was loaded in that run (header / reconciliation checks, or a run with no new rows) | a batch id is only allocated for new records |
| `dq_logs.MESSAGE` | `DQ_STATUS = PASSED` | the message lists failures only |
| `dq_results.CHECKED_COUNT`, `FAILED_COUNT`, `EXPECTED_VALUE`, `ACTUAL_VALUE` | `STATUS = SKIPPED` (e.g. *needs 3 earlier batches*) or a check that could not run | nothing was measured |
| `dq_results.COLUMN_NAME`, `FAILED_SAMPLE`, `SOURCE_FILE` | table / row rules; passed rules; run-level checks | not applicable |
| `dq_rules.ACCEPTED_VALUES`, `REF_TABLE`, `REF_COLUMN`, `EXPRESSION`, `THRESHOLD`, `COLUMN_NAME` | rule types that do not use them | each rule type uses its own columns |
| `execution_error.EXECUTION_ID`, `error_notification.EXECUTION_ID` | the error happened before a load started (rejected file, failure while reading) | no `execution_log` row exists |
| `execution_error.RECORD_KEY` | non data-quality errors | it holds the failing rule id |
| `execution_error.RECORD_PAYLOAD` | RUNTIME / FILE_VALIDATION errors logged before 2026-12-28 | newer rows store the traceback or expected vs actual |
| `execution_error.SOURCE_FILE` | errors not tied to a file | |
| `object_config.SCD_TYPE` | STAGE, BRONZE, gold facts, `DIM_DATE` | SCD applies to silver tables and gold dimensions with history |
| `silver_quarantine.RESOLVED_*` | the record is still `OPEN` / `EXHAUSTED` | filled when it loads |

**Fixed on 2026-12-28** (code + one-off backfill `sql/metadata/upgrade/2026_12_28_metadata_null_backfill.sql`):

| Was NULL / wrong | Cause | Now |
|---|---|---|
| `batch_log.JOB_ID`, `TASK_KEY`; `dq_results.TASK_KEY`; `dq_logs.TASK_KEY` (all rows) | notebooks pass only `run_id` | `RunContext` reads `jobId` / `taskKey` from the notebook context; serverless job runs carry `jobId` but no `taskKey`, so every layer notebook passes `default_task_key=<layer>_<object>` (the task naming rule) and DQ uses the same rule; history backfilled from `system.lakeflow.job_run_timeline` and `execution_log` (re-run 2026-12-28 for the runs between the two fixes) |
| `batch_log.EXECUTED_BY` = `SPARK-<uuid>` | `getpass` returns the serverless session user | `current_user()` (the job's run-as identity) |
| `execution_error.EXECUTION_ID`, `error_notification.EXECUTION_ID` | errors and notifications written by the DQ step were not linked to their load | linked to the latest `execution_log` row of the run, object and layer |
| `execution_error.RECORD_PAYLOAD` | DQ errors without a sample; runtime errors without detail | failing values, or `EXPECTED …; ACTUAL …`; runtime errors store the traceback; bronze / silver / gold `expression` rules now sample up to 5 failing keys |
| `object_state.LAST_LOAD_DATE` (BRONZE / SILVER / GOLD) | only stage passed a date | every layer sets the CST date of its last load |
| `v_pipeline_issues.CHECK_QUERY` ids unquoted | `''` is not an escaped quote in Databricks SQL | literals with a quote use double quotes |

## Tables

```
object_config (1) ──── (*) object_state   (one row per object and layer)
      │
      └── (1) ──── (*) execution_log (1) ──── (*) execution_error
                                    (1) ──── (*) error_notification
dq_rules (1) ──── (*) dq_results          dq_logs: one summary per stage table per run
batch_log: one 5-digit batch per run      delivery_log: one row per simulated delivery
```

| Table | Grain | Purpose |
|---|---|---|
| `object_config` | one row per source object | what to load (system, format, delta column, active) + its last execution (run, layer, status) |
| `object_state` | one row per source object | stage watermark in epoch milliseconds (`WATERMARK`), the delta column it came from (`DELTA_COLUMN`), and load progress |
| `execution_log` | one row per object × layer × file | audit trail: status, start / end, rows inserted / updated / deleted |
| `execution_error` | one row per error | file validation (rejected file), data quality (failed ERROR rule) and runtime (load exception) errors |
| `error_notification` | one row per failed task | the alert raised, to whom, and its status (`LOGGED`; the job's on-failure email delivers it) |
| `batch_log` | one row per run that loaded rows | the 5-digit `LH_BATCH_ID` |
| `delivery_log` | one row per delivery | what `put_delivery_s3` wrote to S3 and the volume |
| `dq_rules` | one row per rule | data-quality rules per stage table (written by the stage DDL scripts) |
| `dq_results` | one row per rule per file / run | each check's outcome |
| `dq_logs` | one row per stage table per run | checks passed / failed (ERROR, WARN) / skipped, and the overall DQ status |

Keys are declared as Unity Catalog `PRIMARY KEY` / `FOREIGN KEY` constraints. They are
informational (not enforced by Delta); the framework guarantees them.

### Parallel tasks and concurrent writes

The tasks of a job run in parallel, and each one updates its own row of `object_config` (last execution) and
`object_state` (watermark), often in the same second. Both tables use liquid clustering (`CLUSTER BY (layer,
object_id)`) and deletion vectors, which turns on Delta row-level concurrency, so updates of different rows do not
conflict. On top of that, `set_last_execution`, `mark_success` and `mark_failure` retry a Delta concurrent-write
conflict up to 4 times with backoff (`framework/retry.py`). If the status still cannot be written, the task logs a
`STATUS_NOT_WRITTEN` row in `execution_error` and fails, so a stale status (for example `RELOAD`) is never missed.

### object_config – one row per source object and layer

| Column | Example (STAGE / BRONZE) | Meaning |
|---|---|---|
| `OBJECT_ID` | `5` | surrogate id of the object, the same in every layer (PK with `LAYER`) |
| `OBJECT_NAME` | `CUSTOMERS` | object name in UPPER CASE (the code uses it in lower case as file prefix and table name) |
| `LAYER` | `STAGE` / `BRONZE` | layer this row configures: STAGE / BRONZE / SILVER / GOLD (gold tables have object_id 101+) |
| `SOURCE_SYSTEM` | `SALESFORCE` | system of record → `LH_SOURCE_SYSTEM`, schemas `stage_salesforce` / `bronze_salesforce`, folder `raw/salesforce/` |
| `SOURCE_FORMAT` | `CSV` / `DELTA` | what the layer reads: csv / json / parquet files (STAGE), a delta table (BRONZE) |
| `SOURCE_LOCATION` | `raw/salesforce` / `RETAIL_INSIGHTS.STAGE_SALESFORCE.CUSTOMERS` | where the layer reads from: landing folder (STAGE), stage table (BRONZE) |
| `TARGET_TABLE` | `RETAIL_INSIGHTS.STAGE_SALESFORCE.CUSTOMERS` / `RETAIL_INSIGHTS.BRONZE_SALESFORCE.CUSTOMERS` | table the layer writes |
| `BUSINESS_KEY` | `CUSTOMER_ID` | key column(s), comma-separated (inventory: `STORE_ID,PRODUCT_ID`) – MERGE key |
| `SCD_TYPE` | `2` | SILVER and GOLD dimensions: 2 = history (new version per change), 1 = latest value; NULL otherwise |
| `DELTA_COLUMN` | `SYSTEMMODIFIEDDATE` / `LH_LOADED_DTS` | column compared with `object_state.WATERMARK`: STAGE = SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE (epoch ms), BRONZE = stage `LH_LOADED_DTS` (epoch ms), SILVER = `_commit_version` (bronze Delta commit version, Change Data Feed), GOLD = silver `LH_BATCH_ID` |
| `IS_ACTIVE` | `true` | only active rows are processed |
| `UPDATED_AT` | | last change of the row (config or last execution) |
| `DELIVERY_MODE` | `INCREMENTAL` | baseline first, then changes |
| `LAST_RUN_ID` | `354035052200006` | job run id of the last execution of this layer |
| `LAST_EXECUTION_STATUS` | `SUCCESS` | outcome of the last execution of this layer: SUCCESS · FAILED (load crashed) · ERROR (loaded, but a data-quality ERROR rule or a rejected file failed it) · RELOAD (set by hand: the next run of this layer rebuilds its table – STAGE reloads every archived file, BRONZE merges every stage row again) |

Each layer has its own row, so its status and RELOAD never collide with another layer's.
Derived in code, not stored: file name `<object_name>_<YYYYMMDD>.<source_format>`, columns never loaded
(`customers.loyalty_tier`, only in pre-Dec-2026 archives).

### object_state – one row per source object and layer (its watermark)

| Column | Example | Meaning |
|---|---|---|
| `OBJECT_ID` | `5` | FK to object_config (`OBJECT_ID`, `LAYER`); PK with `LAYER` |
| `OBJECT_NAME` | `customers` | same as object_config, for readability |
| `LAYER` | `STAGE` | layer the watermark belongs to: STAGE, BRONZE, SILVER, GOLD |
| `DELTA_COLUMN` | `SYSTEMMODIFIEDDATE` | column the watermark was taken from (STAGE: the source delta column, BRONZE: `LH_LOADED_DTS`) – a load stops if `object_config.DELTA_COLUMN` no longer matches |
| `WATERMARK` | `1769035764000` | STAGE: highest delta column value loaded, epoch **milliseconds** (UTC) – read it with `timestamp_millis(watermark)`; BRONZE: epoch **milliseconds** of the stage `LH_LOADED_DTS` of the last stage batch merged (e.g. `1798471200123`, read it with `timestamp_millis(watermark)`); SILVER: the last bronze commit version read from its Change Data Feed (e.g. `14`). The next load reads only rows above it (0 = everything) |
| `LAST_LOAD_DATE` | `2026-12-27` | processing date of the last delivery loaded (its archive folder) |
| `LAST_LOADED_RUN_ID` | `326494905325307` | job run of the last successful load (runs with no new files leave it as is) |
| `LAST_SUCCESS_AT` | | when the last successful load finished |
| `CONSECUTIVE_FAILURES` | `0` | failed loads in a row since the last success |
| `UPDATED_AT` | | last change of the row |

The outcome of the last run is not repeated here: it is `object_config.LAST_EXECUTION_STATUS`.

### execution_log – one row per object, layer and execution (stage: per file)

`OBJECT_ID`, `OBJECT_NAME`, `EXECUTION_ID` (PK), `RUN_ID`, `LAYER`, `STATUS` (RUNNING / SUCCEEDED / FAILED / SKIPPED),
`START_TS`, `END_TS`, `ROWS_INSERTED`, `ROWS_UPDATED`, `ROWS_DELETED`. Per-file detail (source file, batch, rows read,
watermark before / after) is in `dq_results` (reconciliation rules), `object_state` and the stage rows' LH columns.

## Python modules – `src/retail_insights/framework/`

| Module | Main API | What it does |
|---|---|---|
| `config.py` | `FrameworkConfig.from_yaml()`, `load_object_configs()` | environment settings + object_config rows |
| `run_context.py` | `RunContext.from_params()` | run_id / job_id / task_key for every log row |
| `state.py` | `get_state()`, `mark_success()`, `mark_failure()` | object_state per object and layer: read / set the watermark |
| `execution.py` | `ExecutionLogger`, `Layer`, `Status` | context manager: one execution_log row, RUNNING → SUCCEEDED / SKIPPED / FAILED with row counts |
| `errors.py` | `log_error()` | one execution_error row |
| `notifications.py` | `notify()` | one error_notification row (the job's on-failure email delivers it) |
| `batch.py` | `allocate_batch()` | the run's 5-digit batch id (batch_log) |
| `landing.py` | `dated_rel_path()` | archive/ and error/ paths (processing date, no overwrite) |
| `stage.py`, `stage_load.py` | `LH_STAGE_COLUMNS`, `add_lh_columns()`, `epoch_millis()` | stage layout and the delta-column comparison |
| `s3_bridge.py` | `s3_client()`, `mirror_moves()` | S3 ↔ landing volume (put_delivery_s3) |

The stage load is `retail_insights.macros` (`get_increment_stage` and its helpers), called by one notebook per table;
data-quality checks are `tests/` (`DQRun`). See [stage-layer.md](stage-layer.md) and [data-quality.md](data-quality.md).

## Run lifecycle (one stage task)

```
execution_log RUNNING ─► load new rows ─┬─► SUCCEEDED ─► object_state watermark set (layer STAGE)
                                        └─► exception  ─► execution_log FAILED, execution_error RUNTIME,
                                                          object_state consecutive_failures +1,
                                                          error_notification, task fails (no retries)
then data-quality checks ─► object_config.last_execution_status = SUCCESS | ERROR | FAILED
```

## Recovery

- The watermark moves only after a load **succeeds**, so a failed file is loaded by the next run (Repair run).
- Tasks have no retries (`max_retries: 0`): a retry would find the file archived and hide a failure.
- `CONSECUTIVE_FAILURES` shows objects that keep failing; it resets to 0 on the next success.
- `object_config.last_execution_status = 'RELOAD'` (set by hand) rebuilds a stage table from its archived files.

## Notifications

Free Edition serverless restricts outbound network access, so the framework records alerts in
`error_notification` (status `LOGGED`) and prints them to the job output. Delivery is handled by
Databricks Workflows email notifications on task failure (Phase 7).

## Validation

- Run `sql/metadata/01_create_metadata_tables.sql` and `02_seed_object_config.sql` in the SQL Editor (once).
- Check: `SELECT * FROM retail_insights.metadata.object_config` / `object_state`.

## batch_log (Phase 4.3)

One row per pipeline run: `BATCH_ID` (5 digits, 10001 upward, = `LH_BATCH_ID`), `RUN_ID`, `JOB_ID`,
`TASK_KEY`, `EXECUTED_BY`, `CREATED_AT`. `dq_results.BATCH_ID` and `dq_logs.BATCH_ID` link checks to their batch.
Allocated by `framework.batch.allocate_batch()`; idempotent per run, never reused.

### silver_quarantine – silver rows waiting to load (self-healing)

One open entry per object and key: `QUARANTINE_ID`, `OBJECT_NAME`, `TARGET_TABLE`, `BUSINESS_KEY`, `LH_KEY_HASH`,
`BRONZE_BATCH_ID`, `BRONZE_ROW_ID`, `REASONS` (e.g. `missing parent: orders.ORDER_ID = O0123`), `RECORD` (the bronze
row as JSON), `STATUS` (OPEN → RESOLVED, or EXHAUSTED after 3 tries – still retried), `ATTEMPTS`, `FIRST_SEEN_DTS`,
`LAST_ATTEMPT_DTS`, `RESOLVED_DTS`, `LAST_RUN_ID`, `RESOLVED_RUN_ID`, `RESOLVED_BATCH_ID`. Every silver run retries
the entries that are not RESOLVED before it loads the new bronze commits (Change Data Feed). See [silver-layer.md](silver-layer.md).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
