# Metadata Framework

A metadata-driven framework: **one set of reusable PySpark functions processes every table**,
driven by rows in `retail_insights.metadata`. Adding a new source object means inserting a row
in `object_config`, not writing a new pipeline.

## Tables

```
object_config (1) ──── (1) object_state
      │
      └── (1) ──── (*) execution_log (1) ──── (*) execution_error
                                    (1) ──── (*) error_notification
dq_rules (1) ──── (*) dq_results          dq_logs: one summary per stage table per run
batch_log: one 5-digit batch per run      delivery_log: one row per simulated delivery
```

| Table | Grain | Purpose |
|---|---|---|
| `object_config` | one row per source object | what to load (system, format, delta column, active) + its last execution (run, layer, status) |
| `object_state` | one row per source object | stage watermark as epoch seconds (`watermark_epoch`), the delta column it came from (`watermark_column`), and load progress |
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

### object_config – one row per source object

| Column | Example | Meaning |
|---|---|---|
| `object_id` | `5` | surrogate id (PK) |
| `object_name` | `customers` | file prefix and stage table name |
| `source_system` | `SALESFORCE` | system of record → `LH_SOURCE_SYSTEM`, schema `stage_salesforce`, folder `raw/salesforce/` |
| `source_format` | `csv` | csv / json / parquet |
| `watermark_column` | `SYSTEMMODIFIEDDATE` | stage delta column: SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE |
| `is_active` | `true` | only active objects are processed |
| `updated_at` | | last change of the row (config or last execution) |
| `delivery_mode` | `INCREMENTAL` | baseline first, then changes |
| `last_run_id` | `354035052200006` | job run id of the last execution (any layer) |
| `last_layer` | `STAGE` | layer of the last execution: STAGE / BRONZE / SILVER / GOLD |
| `last_execution_status` | `SUCCESS` | outcome of the last execution: SUCCESS · FAILED (load crashed) · ERROR (loaded, but a data-quality ERROR rule or a rejected file failed it) · RELOAD (set by hand: the next run empties the stage table and reloads every archived file) |

Derived in code, not stored: stage table `stage_<lower(source_system)>.<object_name>`, file name
`<object_name>_<YYYYMMDD>.<source_format>`, columns never loaded (`customers.loyalty_tier`, only in pre-Dec-2026 archives).

### object_state – one row per source object (the stage watermark)

| Column | Example | Meaning |
|---|---|---|
| `object_id` | `5` | FK to object_config (PK) |
| `object_name` | `customers` | same as object_config, for readability |
| `watermark_column` | `SYSTEMMODIFIEDDATE` | delta column the watermark was taken from (a load stops if `object_config.watermark_column` no longer matches) |
| `watermark_epoch` | `1768939644` | highest delta column value in stage, epoch seconds (UTC); the next load reads only rows above it (0 = everything) |
| `watermark_ts` | `2026-01-20 20:07:24` | `watermark_epoch` as a timestamp, for reading |
| `last_load_date` | `2026-12-27` | processing date of the last delivery loaded (its archive folder) |
| `last_loaded_run_id` | `326494905325307` | job run of the last successful load (runs with no new files leave it as is) |
| `last_success_at` | | when the last successful load finished |
| `consecutive_failures` | `0` | failed loads in a row since the last success |
| `updated_at` | | last change of the row |

The outcome of the last run is not repeated here: it is `object_config.last_execution_status`.

### execution_log – one row per object, layer and execution (stage: per file)

`object_id`, `object_name`, `execution_id` (PK), `run_id`, `layer`, `status` (RUNNING / SUCCEEDED / FAILED / SKIPPED),
`start_ts`, `end_ts`, `rows_inserted`, `rows_updated`, `rows_deleted`. Per-file detail (source file, batch, rows read,
watermark before / after) is in `dq_results` (reconciliation rules), `object_state` and the stage rows' LH columns.

## Python modules – `src/retail_insights/framework/`

| Module | Main API | What it does |
|---|---|---|
| `config.py` | `FrameworkConfig.from_yaml()`, `load_object_configs()` | environment settings + active objects in load order |
| `run_context.py` | `RunContext.from_params()` | run_id / job_id / task_key for every log row |
| `state.py` | `get_state()`, `mark_success()`, `mark_failure()` | watermark read / advance (never backwards) |
| `execution.py` | `ExecutionLogger` | context manager: RUNNING → SUCCEEDED / SKIPPED / FAILED with counts |
| `errors.py` | `log_error()`, `log_errors_df()` | single error or bulk rejected records (JSON payload) |
| `notifications.py` | `notify()` | writes `error_notification`; delivery via Workflows (Phase 7) |
| `retry.py` | `run_with_retry()` | exponential backoff; non-retryable errors fail fast |
| `sql_runner.py` | `run_sql_file()` | runs repo `.sql` scripts from notebooks |
| `pipeline.py` | `run_object_load()` | ties everything together for one object |

### How a layer uses it

```python
from retail_insights.framework import FrameworkConfig, RunContext, load_object_configs, run_object_load

cfg = FrameworkConfig.from_yaml(".../config/environments/dev.yaml")
ctx = RunContext.from_params(run_id=dbutils.widgets.get("run_id"))

for obj in load_object_configs(spark, cfg):            # dimensions first, then facts
    def work(ex):                                       # the only layer-specific code
        df = spark.read.format(obj.source_format).options(**obj.source_options).load(path)
        ...                                             # MERGE into obj.bronze_table
        ex.counts.read, ex.counts.inserted = n_read, n_inserted
        ex.watermark_after = max_cdc_ts
    run_object_load(spark, cfg, ctx, obj, layer="BRONZE", work=work,
                    load_type="incremental", load_date=d, source_file=path)
```

## Run lifecycle

```
attempt 1 ─► execution_log RUNNING ─► work() ─┬─► SUCCEEDED ─► object_state watermark advanced
                                              ├─► SKIPPED   ─► state untouched (nothing new)
                                              └─► exception ─► execution_log FAILED
                                                              execution_error WARNING ─► wait 30 s ─► attempt 2
                                                              ... wait 60 s ─► attempt 3
                                                              all failed ─► execution_error CRITICAL
                                                                            object_state consecutive_failures +1
                                                                            error_notification ERROR
```

## Recovery and idempotency

- Watermarks move only after a load **succeeds**, so a failed run is simply retried on the next run.
- `mark_success` uses `greatest()`: replaying an older `load_date` can never move a watermark backwards.
- Each attempt must be idempotent (Bronze/Silver use `MERGE` on `primary_keys`), so a retry after a
  partial write cannot create duplicates.
- `consecutive_failures` shows objects that keep failing; it resets to 0 on the next success.

## Notifications

Free Edition serverless restricts outbound network access, so the framework records alerts in
`error_notification` (status `LOGGED`) and prints them to the job output. Delivery is handled by
Databricks Workflows email notifications on task failure (Phase 7).

## Validation

- Run `sql/metadata/01_create_metadata_tables.sql` and `02_seed_object_config.sql` in the SQL Editor (once).
- Check: `SELECT * FROM retail_insights.metadata.object_config` / `object_state`.

## batch_log (Phase 4.3)

One row per pipeline run: `batch_id` (5 digits, 10001 upward, = `LH_BATCH_ID`), `run_id`, `job_id`,
`task_key`, `executed_by`, `created_at`. `dq_results.batch_id` and `dq_logs.batch_id` link checks to their batch.
Allocated by `framework.batch.allocate_batch()`; idempotent per run, never reused.
