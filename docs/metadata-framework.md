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
| `object_config` | one row per source object | what to load, from where, which keys, retries, targets |
| `object_state` | one row per source object | stage watermark as epoch seconds (`last_watermark_epoch`) and the delta column it came from (`last_watermark_column`) |
| `execution_log` | one row per object × layer × file | audit trail with row counts, timings, watermark before/after |
| `execution_error` | one row per error | file validation (rejected file), data quality (failed ERROR rule) and runtime (load exception) errors |
| `error_notification` | one row per failed task | the alert raised, to whom, and its status (`LOGGED`; the job's on-failure email delivers it) |
| `batch_log` | one row per run that loaded rows | the 5-digit `LH_BATCH_ID` |
| `delivery_log` | one row per delivery | what `put_delivery_s3` wrote to S3 and the volume |
| `dq_rules` | one row per rule | data-quality rules per stage table (written by the stage DDL scripts) |
| `dq_results` | one row per rule per file / run | each check's outcome |
| `dq_logs` | one row per stage table per run | checks passed / failed (ERROR, WARN) / skipped, and the overall DQ status |

Keys are declared as Unity Catalog `PRIMARY KEY` / `FOREIGN KEY` constraints. They are
informational (not enforced by Delta); the framework guarantees them.

### object_config – key columns

| Column | Example | Used for |
|---|---|---|
| `object_name` | `customers` | landing folder, file prefix, logging |
| `source_format`, `source_options` | `csv`, `{header: true}` | how Bronze reads the file |
| `landing_subpath` | `raw/retail_pos/customers` | where to look for files |
| `file_name_regex` | `^customers_(\d{8})\.csv$` | file-level validation (checks 1, 2, 7) |
| `primary_keys` | `[customer_id]` / `[store_id, product_id]` | MERGE and de-duplication |
| `watermark_column`, `cdc_op_column`, `cdc_delete_value` | `cdc_ts`, `cdc_op`, `D` | incremental + CDC processing |
| `bronze_table`, `silver_table`, `gold_table`, `gold_scd_type` | `gold.dim_customer`, `SCD2` | targets per layer |
| `load_order` | 10 → 40 | dimensions before facts |
| `max_retries`, `retry_delay_seconds` | 2, 30 | retry policy (30 s, then 60 s) |
| `notify_on_failure`, `notification_recipients` | true | alerting |
| `is_active`, `dq_enabled` | true | switches without code changes |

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
                                                                            object_state FAILED (+1)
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
`task_key`, `executed_by`, `created_at`. `execution_log.batch_id` links each execution to its batch.
Allocated by `framework.batch.allocate_batch()`; idempotent per run, never reused.
