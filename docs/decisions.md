# Architecture Decision Log

Short records of the key design decisions. These feed the final design document.

---

## ADR-001 – Databricks Free Edition with S3 as system of record
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Context.** The brief calls for AWS S3 as the data lake and Unity Catalog external locations.
Databricks Free Edition does not support custom storage locations (no S3 storage credentials /
external locations). A classic AWS workspace would require a VPC, NAT gateway and EC2, which
consume AWS credits.

**Decision.** Keep source files in an S3 bucket as the system of record, and mirror them into a
Unity Catalog Volume (`retail_insights.landing.raw_files`) for ingestion. Only S3 is used on AWS.

**Consequences.**
- Near-zero AWS cost (S3 storage only; no NAT gateway, EC2, Glue).
- Ingestion code reads from a configurable `landing_root`
  (`config/environments/dev.yaml`). Moving to direct S3 on a paid workspace is a config change.
- Storage credentials, external locations and external tables are documented but not provisioned.

---

## ADR-002 – Catalog name `retail_insights`; schemas per medallion layer
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** One catalog, `retail_insights`, with schemas `landing`, `bronze`, `silver`, `gold`,
`metadata`.

**Why.** Schema-per-layer allows layer-level grants (e.g. BI users read only `gold`), and keeps
framework metadata (`metadata`) separate from business data.

**Update (Phase 3).** The framework schema was renamed from `control` to `metadata` to describe its
contents (configuration, state and logs). The empty `control` schema was dropped after the tables were
recreated in `metadata`.

**Note.** Unity Catalog does not support `ALTER CATALOG ... RENAME`. The initial `retail_dev`
catalog (empty) was replaced by creating `retail_insights` and dropping `retail_dev`.

---

## ADR-003 – OAuth / console access only; no secrets in Git
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** No access keys or tokens are stored in the repository. S3 uploads happen through the
AWS console; Databricks access uses the workspace UI / OAuth. `.env.example` holds placeholders only.

---

## ADR-004 – Private GitHub repository during build
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** `retail-insights-data-platform` is private while under construction and will be made
public as a portfolio project once complete and reviewed.

---

## ADR-046 – Bronze merges each delivered file separately

**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted

**Context.** Bronze kept the newest version per key of each stage batch. A stage RELOAD puts every archived file into
one batch, so the intermediate versions inside that batch never reached bronze, and silver SCD2 could not see them
(the stores manager change of 2026-01-02 was lost by the 2026-12-27 RELOAD).

**Decision.** Within a stage batch, bronze runs one MERGE per `LH_SOURCE_FILE_PATH`, in delivery order (lowest
`LH_ROW_ID` first). Hourly batches hold one file per table, so they behave exactly as before.

**Consequences.** A RELOAD keeps every delivered version as its own bronze commit; silver reads them commit by commit
through the Change Data Feed. Versions already lost by the earlier RELOAD are not rebuilt automatically (see the
stores note in silver-layer.md).

## ADR-047 – CI on every pull request, CD with a Databricks Asset Bundle

**Date:** 2026-12-28 · **Phase:** 7 · **Status:** Accepted

**Context.** Jobs were created by pasting `jobs/*.yml` into the Jobs UI, and nothing checked a pull request before it
was merged. Going live needs repeatable deployment from `main` and a gate in front of it.

**Decision.** GitHub Actions `ci.yml` runs lint, compile and unit tests (framework rules, bronze versions on local
Spark, job files, bundle, credential scan) on every pull request into `dev` / `main`. `cd.yml` runs on every merge
into `main`: the same checks, `databricks bundle validate`, an optional approval, then `databricks bundle deploy -t
prod`. `databricks.yml` includes the unchanged job files and only overrides the Git branch (`main`) and the alert
email (a variable fed from a GitHub secret). The existing jobs are bound to the bundle once, so their ids, schedules
and run history stay.

**Outcome.** Live on 28 Dec 2026: the five jobs were bound by id on the first CD run, deployed from `main` and verified
by the pipeline itself. Job settings now change only through a merge into `main`.

**Consequences.** Job settings live in Git and deploy the same way every time; secrets stay in GitHub / Databricks.
DDL and SQL alerts remain manual, reviewed steps.

## ADR-045 – Run identity from the notebook context; every metadata NULL accounted for
**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted

**Decision.** `RunContext.from_params` reads `jobId` / `taskKey` from the Databricks notebook context and the run-as
identity from `current_user()`, instead of expecting them as parameters (the jobs only pass `run_id`) and using
`getpass` (which returns the serverless Spark session id). The DQ step links its errors and notifications to the
latest `execution_log` row of the run, object and layer; runtime errors keep their traceback; every layer sets
`last_load_date`. Older rows were repaired once with `sql/metadata/upgrade/2026_12_28_metadata_null_backfill.sql`
(job ids from `system.lakeflow.job_run_timeline`).

**Why.** A metadata row that cannot be tied to its job, task, identity and load is hard to investigate; the job
YAML stays unchanged (no extra parameters to keep in sync across 46 tasks).

**Consequences.** The NULLs left are by design and listed in metadata-framework.md (*Which NULLs are expected*).
Interactive runs keep `JOB_ID` / `TASK_KEY` NULL.

## ADR-044 – Email alerts: job notifications + hourly SQL alerts with a check query
**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted

**Decision.** (1) Every job emails *On failure* and *On duration warning* (skipped / canceled runs muted); the
warning comes from a `health` rule `RUN_DURATION_SECONDS` sized to the job's slot (5 / 15 / 20 / 20 / 30 min).
(2) A view `metadata.v_pipeline_issues` turns failed loads, logged errors, failed data-quality rules and exhausted
quarantine records into one row each with a `CHECK_QUERY`. (3) Two Databricks SQL alerts (*Pipeline Errors* for
ERROR / CRITICAL, *Pipeline Warnings* for WARN / WARNING) run hourly at :58 over the last 60 minutes and email the
rows with a custom template.

**Why.** Free Edition serverless cannot send mail from the code (no outbound SMTP), and job emails say only that a
task failed. The SQL alerts reach WARN rules and quarantine (which never fail a task) and put the investigating SQL
in the email. Non-overlapping hourly windows email each problem once; *Always* keeps a second bad hour from going
silent.

**Consequences.** Addresses live in the workspace UI, not in Git. A problem recorded between :58 and the hour
boundary is covered by the next window. Exhausted quarantine is reported once (on the 3rd try). Pause the alerts
with the jobs.

## ADR-043 – Pipeline Ops pages in the same Power BI report
**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted

**Decision.** Track the platform from the metadata tables in four extra pages of `retail-insights.pbix`:
Pipeline Health, Data Quality Scorecard, Watermarks & Freshness, Errors & Quarantine. Seven `Ops *` Import queries
read `execution_log`, `dq_results`, `dq_logs`, `object_state` + `object_config`, `execution_error`,
`silver_quarantine` and `batch_log`, and add CST columns. Ops pages get their own navigation bar and slicers.

**Why.** One file and one refresh show both the business numbers and whether the hourly pipeline behind them is
healthy. Separate navigation and unsynced slicers keep the two audiences apart (Year/Region do not apply to runs).
The quarantine `RECORD` payload is left out to keep the model small and free of row data.

**Consequences.** The ops pages are as fresh as the last refresh. `Max Hours Since Success` is computed at refresh
time. Adding a metadata table means a new `Ops` query.

## ADR-042 – Hourly schedules for the five jobs
**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted (replaces the daily, paused schedules)

**Decision.** All five Lakeflow jobs run every hour, America/Chicago, schedules on:
`landing_load` :00 · `stage_load` :05 · `bronze_load` :20 · `silver_load` :40 · `gold_load` :00 (the silver of
the hour before). Quartz crons `0 0 * * * ?`, `0 5 * * * ?`, `0 20 * * * ?`, `0 40 * * * ?`, `0 0 * * * ?`.

**Why.** A fresh simulated day flows through every layer each hour, so the platform runs like a production
pipeline and the dashboards change during the day. The gaps fit the measured run times (stage ~9 min, bronze ~4,
silver ~10); `max_concurrent_runs: 1` + queueing and the per-layer watermarks absorb a late run. landing (1 task)
and gold (at most 4) share :00 within the Free Edition limit of 5 concurrent job tasks.

**Consequences.** 24 simulated days per real day; more serverless usage (Free Edition fair-usage limit) – pause the
schedules when not needed.

---

## ADR-041 – UPPER CASE metadata: column names and stored names / codes
**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted

**Context.** The metadata tables mixed lower case column names with UPPER CASE codes (`layer = STAGE`) and lower
case names (`object_name = payments`, `rule_type = not_null`).

**Decision.**
- Every column of the 11 metadata tables is UPPER CASE (`sql/metadata/01_create_metadata_tables.sql`).
- Names and codes are stored UPPER CASE: object and table names, rule ids / groups / types, column names, task
  keys, error types and codes, layers, statuses, severities, delta columns (`_COMMIT_VERSION`).
- Also UPPER CASE: file paths, emails, messages, descriptions, reasons, samples (paths are read back in lower case,
  S3 and the volume are case-sensitive). Kept as they are: dq_rules EXPRESSION and ACCEPTED_VALUES (compared with
  the data and with file names) and silver_quarantine RECORD (exact copy of the rejected row).
- The code converts at the boundary (`framework/naming.py`): `up()` on every write and lookup (lookups compare
  `upper(...)`), `lower_keys()` on rows read back, `upper_names()` for DataFrames appended to dq_results /
  dq_logs. Inside the code, object and table names stay lower case (notebooks, files, folders).
- Existing workspaces: one-time upgrade scripts in `sql/metadata/upgrade/` (back up, recreate with `01`,
  copy back in UPPER CASE, compare row counts, drop the backups).

**Why.** One consistent case for everything a person reads or queries in metadata; Spark resolves column names
case-insensitively, so SQL keeps working either way.

---

## ADR-040 – Bronze watermark in epoch milliseconds (stage `LH_LOADED_DTS`)
**Date:** 2026-12-28 · **Phase:** 6 · **Status:** Accepted (replaces the bronze watermark part of ADR-035)

**Context.** Stage stores its watermark as epoch ms of the source delta column. Bronze stored the last stage
`LH_BATCH_ID` merged (e.g. 10039), so the two watermarks in `object_state` had different units.

**Decision.**
- BRONZE rows: `delta_column = LH_LOADED_DTS`; the bronze watermark = epoch ms (UTC) of the latest `LH_LOADED_DTS`
  of the last stage batch merged. Bronze reads stage rows with `unix_millis(LH_LOADED_DTS) > watermark`, still one
  stage batch at a time, oldest first, and moves the watermark after every batch.
- An existing watermark with `delta_column = LH_BATCH_ID` is converted automatically on the next run
  (`migrate_bronze_watermark`): the latest `LH_LOADED_DTS` of the stage batches up to that batch id.
- Re-running `sql/metadata/02_seed_object_config.sql` sets the BRONZE rows to `LH_LOADED_DTS`.

**Why.** Stage and bronze watermarks share one unit (epoch ms, readable with `timestamp_millis`), and the bronze
watermark says *when* stage data was merged up to. Batch ids still give the merge order and the lineage
(`LH_STAGE_BATCH_ID`). Silver keeps the Delta commit version (CDF needs it) and gold the silver batch id.

---

## ADR-039 – S3 sync at the end of stage_load; processing date in local time
**Date:** 2026-12-27 · **Phase:** 8 · **Status:** Accepted

**Decision.** (1) `stage_load` gets a last task, `sync_s3_archive` (`run_if: ALL_DONE`), that applies the volume's
`archive/` and `error/` moves to S3 right after the 10 stage tables and fails if a loaded file is still stuck in S3
`raw/`. `put_delivery_s3` keeps its own sync as a safety net. The stage notebooks still never call S3.
(2) The processing date (archive folder `YYYY/MM/DD`, `LH_LOAD_DATE`, `object_state.last_load_date`) is the date in
`timezone` of `dev.yaml` (America/Chicago): the job passes `run_date = {{job.start_time.iso_datetime}}` (UTC) and
`processing_date()` converts it.

**Why.** (1) Until the next `landing_load`, S3 `raw/` kept every file the stage load had already loaded, which looked
like files that were never loaded. (2) `{{job.start_time.iso_date}}` is the UTC date: a run at 22:10 in Chicago
(04:10 UTC) filed the delivery under the next day.

**Trade-off.** One more task (about a minute of serverless time) per run; the time zone is one more setting to keep
right when the project moves.

## ADR-038 – Concurrent writes to the metadata tables
**Date:** 2026-12-27 · **Phase:** 6 · **Status:** Accepted

**Decision.** `object_config` and `object_state` get liquid clustering (`CLUSTER BY (layer, object_id)`) and deletion
vectors (row-level concurrency). The framework retries Delta concurrent-write conflicts on these tables (1, 2, 4, 8 s
+ jitter, 5 tries), and a status that still cannot be written is logged as `STATUS_NOT_WRITTEN` and fails the task
instead of only being printed.

**Why.** Parallel root tasks (e.g. stage suppliers, stores and promotions, which exit quickly when no file arrived)
update `object_config` in the same millisecond; Databricks flagged "avoid concurrent commands on object_config". The
writes succeeded, but a lost status would have gone unnoticed, and a stale `RELOAD` would rebuild a table again.

**Trade-off.** A retry can add a few seconds to a task; failing a task whose data loaded is louder, but a wrong
status is worse than a red task.

## ADR-037 – Silver reads bronze with Change Data Feed; portable jobs and end-to-end DDL
**Date:** 2026-12-27 · **Phase:** 6 · **Status:** Accepted

**Decision.** Silver no longer selects bronze rows by `LH_BATCH_ID > watermark`. It reads the bronze **Delta Change
Data Feed** (CDF is on in every bronze DDL): commits after `object_state.watermark`, which is now the last bronze
commit version loaded (`object_config.delta_column = _commit_version`). Only `insert` / `update_postimage` rows are
read, one row per key and commit, and the commits load one at a time. A new column `LH_BRONZE_COMMIT_VERSION` keeps
the lineage. If the feed is not readable for the range (VACUUM, table re-created) the run loads a bronze snapshot.
The jobs run their notebooks from GitHub (`git_source`, branch `dev`) and carry no user path or email.

**Why.** The feed is the change log Delta already keeps: silver touches only rows that changed, does not depend on
how bronze numbers its batches, and is the standard Databricks pattern for layer-to-layer CDC. Reading per commit
with one row per key, plus hash-based MERGE, makes a re-read harmless (no duplicates). `git_source` removes the only
workspace-specific values from the repository, so the same files work in any Databricks account.

**Trade-off.** Old commits disappear after VACUUM / log retention; silver must run within that window (default
7 days) or it falls back to a snapshot and skips intermediate SCD2 versions. Jobs need a GitHub credential linked
in the workspace (the repository is private).

## ADR-036 – Silver (typed, SCD1 / SCD2, quarantine self-healing) and gold (star schema tables + KPI views)
**Date:** 2026-12-27 · **Phase:** 6–7 · **Status:** Accepted

**Decision.**
- Silver tables `silver_<system>.<table>`, loaded from bronze by `LH_BATCH_ID` > watermark, batch by batch.
  Each notebook holds the table's business logic as a `SilverSpec` (types, cleaning, business columns, reject rules,
  parents, lookups); `get_increment_silver` does the rest. SCD2 for customers, products and stores, SCD1 for the
  other 7 (`object_config.scd_type`). Change detection: md5 of the business columns without the modified dates.
- Self-healing at two levels: the watermark moves after each bronze batch (resume from the failed batch), and bad
  rows go to `metadata.silver_quarantine` with their reasons and are retried by every run until they load
  (EXHAUSTED after 3 tries, still retried). Children of a missing parent wait there too (late-arriving parent).
- Silver stores only deterministic columns; anything relative to today (age, days since restock) is in gold views.
- Gold in one schema `gold`: 6 dimensions (SCD2 versions keep the silver `LH_SK`, unknown member -1) and 4 facts as
  Delta tables, loaded by incremental MERGE (`BUILD_SQL` per notebook, watermark = highest silver batch read), with
  point-in-time dimension keys; facts with an unknown member are rebuilt every run. 8 KPI views on top.
- `object_config` gets SILVER rows and GOLD rows (object_id 101+); jobs `silver_load` (08:30) and `gold_load` (09:30),
  paused, performance optimized.

**Why.** The business rules sit next to the table they belong to and drive both the load and its DDL; the framework
code stays generic. Quarantine instead of failing keeps one bad record from blocking a table, and heals the common
cases (parent arrives later, source fixes the record) without anyone re-running anything. Facts as tables keep Power
BI fast; KPIs as views never go stale and need no load.

---

## ADR-035 – Bronze v2: bronze_<system> schemas, layer-wise object_config, md5 hashes, epoch watermark, three jobs
**Date:** 2026-12-27 · **Phase:** 5 · **Status:** Accepted (refines ADR-034)

**Decision.**
- Bronze tables move to one schema per source system, mirroring stage: `bronze_<system>.<table>`
  (DDL `sql/bronze/bronze_<system>/<table>.sql`, notebooks `notebooks/bronze/bronze_<system>/<table>.py`).
  The old `bronze` schema and its tables are dropped.
- `object_config` holds one row per object **and layer** (PK `object_id, layer`), with `source_location`,
  `target_table` and `business_key`; `last_layer` is dropped. STAGE rows: landing folder → stage table, delta column
  SYSTEMMODIFIEDDATE / LASTMODIFIEDDATE. BRONZE rows: stage table → bronze table, delta column `LH_BATCH_ID`.
  `last_execution_status` (and RELOAD) is per layer: a BRONZE RELOAD truncates bronze and merges stage again.
  `object_state` and `execution_log` reference `(object_id, layer)`.
- New bronze LH columns: `LH_ROW_ID` (record sequence, kept on update), `LH_KEY_HASH` = md5 of the business key,
  `LH_ROW_HASH` = md5 of the business columns (replaces `LH_BUSINESS_KEY` and the SHA-256 `LH_HASH_DIFF`).
- Bronze increments on the stage load batch: rows with stage `LH_BATCH_ID` > watermark, merged batch by batch, and the
  watermark is the last stage `LH_BATCH_ID` merged (not `LH_LOADED_DTS`, not a timestamp). *Changed by ADR-040: the bronze
  watermark is now epoch ms of the stage `LH_LOADED_DTS`.*
- `daily_load` is split into `landing_load` (06:00), `stage_load` (06:30) and `bronze_load` (07:30), each with its own
  paused schedule and serverless `PERFORMANCE_OPTIMIZED`.
- Two new bronze rules: `unique.LH_ROW_ID` and `expression.key_hash` (9 per table).

**Why.** Each layer is configured and tracked on its own row, so the notebooks read source, target and key from
metadata instead of hard-coding them, and one layer's status never overwrites another's. The batch id is the unit stage loads in, so bronze replays and
resumes exactly per stage load. md5 keys / row hashes are the usual lakehouse change-detection columns for
silver SCD. Separate jobs let landing, stage and bronze be run, repaired and scheduled independently. A SQL warehouse
size does not affect notebook jobs (serverless job compute; Free Edition offers only 2X-Small), so speed comes from
performance-optimized serverless.

---

## ADR-034 – Bronze: one row per key, MERGE with CDC per stage batch, soft deletes
**Date:** 2026-12-27 · **Phase:** 5 · **Status:** Accepted

**Context.** Stage keeps every delivered version (append-only). Bronze has to show what each source holds now,
including deletes; silver will add SCD1 / SCD2 history. Deliveries did not carry deleted records.

**Decision.**
- `retail_insights.bronze.<table>`: one row per business key (latest version), 17 LH columns + the stage business
  columns as they are. PK + `CLUSTER BY` on the business key; Change Data Feed on for silver.
- Load per stage batch (`LH_BATCH_ID > object_state.watermark`, layer BRONZE, `delta_column = LH_BATCH_ID`): newest
  version per key in the batch, then MERGE: INSERT / UPDATE / soft DELETE (`LH_OPERATION_CHANGE`, `LH_IS_DELETED`,
  `LH_IS_ACTIVE`, `LH_IS_CURRENT`, `LH_DELETED_DTS`). Same or older versions are ignored, so a re-run or replay is a no-op;
  the watermark moves after every batch, so a failure resumes from the failed batch (self-healing).
- Sources deliver deleted records once, with a new business column `IS_DELETED = true` (placed before
  SYSTEMMODIFIEDDATE); stage maps it (or `cdc_op = D` in older files) to `LH_DELETE_FLAG`.
- Separate job `bronze_load` (paused schedule 07:30, after daily_load at 06:30), one notebook per table.
- 7 ERROR rules per bronze table in `dq_rules` (key, flags, stage → bronze reconciliation), checked with the same
  `DQRun` (now layer-aware); rules are scoped by `target_table`, so stage and bronze rule sets never overwrite each other.
- `set_last_execution` never overwrites a `RELOAD` waiting for stage from another layer.

**Why.** Merging per stage batch keeps bronze reproducible from stage and restartable at any batch; soft deletes keep
deleted keys visible for silver SCD2; hash and version columns let silver detect real changes cheaply.

---

## ADR-033 – Pre-bronze cleanup: layer-aware object_state, no upgrade scripts, no dead code
**Date:** 2026-12-27 · **Phase:** 4.5 · **Status:** Accepted

**Decision.**
- `object_state` key is `(object_id, layer)`: each layer keeps its own watermark (STAGE now; BRONZE / SILVER / GOLD
  add their rows). `get_state` / `mark_success` / `mark_failure` take the layer.
- The one-time upgrade scripts (`sql/metadata/03`–`07`) are deleted: the workspace is upgraded and
  `01_create_metadata_tables.sql` / `02_seed_object_config.sql` are the DDL for a fresh environment. Their history
  is in git and ADR-029 to ADR-032.
- Unused framework code is removed: `pipeline.py` / `retry.py` (generic loader with retries, superseded by the
  per-table notebooks and `max_retries: 0`), `sql_runner.py` (ran SQL from Python, against the no-DDL-from-code rule),
  the old file discovery / validation in `landing.py` (replaced by the HEADER data-quality rules), and unused
  config attributes and helpers.

**Why.** Bronze needs its own watermark per object; and the repo should hold only what runs, so the next layer is
built on code that is used and tested.

---

## ADR-032 – delta_column and a millisecond watermark
**Date:** 2026-12-27 · **Phase:** 4.5 · **Status:** Accepted

**Decision.**
- `object_config.watermark_column` → `delta_column` (it names the table's delta column; the watermark is the value).
- `object_state.watermark_epoch` → `watermark`, stored in epoch **milliseconds** (UTC), e.g. `1798388994000`.
  The load compares `unix_millis(<delta column>) > watermark`. `watermark_ts` is dropped: `timestamp_millis(watermark)`
  shows it as a timestamp.
- `object_state.watermark_column` → `delta_column` too, so both tables name the delta column the same way
  (`07_object_state_delta_column.sql`).
- `sql/metadata/06_delta_column_watermark_ms.sql` renames in place and multiplies existing values by 1000 (the
  source delta columns hold whole seconds, so nothing is reloaded or skipped).

**Why.** Milliseconds are the common epoch unit of source systems and APIs and keep sub-second changes apart; one
column per fact.

---

## ADR-031 – Meaningful object_config / object_state column names
**Date:** 2026-12-27 · **Phase:** 4.5 · **Status:** Accepted

**Context.** After ADR-030, `object_config.run_id` and `layer` described the last execution but did not say so.
`object_state` repeated data held elsewhere: `last_load_type` was always `incremental` (= `delivery_mode`), and
`last_run_id` / `last_status` repeated the last execution with different values (SUCCEEDED vs SUCCESS). Its
watermark columns had a `last_` prefix that added nothing, and suppliers / promotions had no epoch watermark.

**Decision.**
- `object_config`: `run_id` → `last_run_id`, `layer` → `last_layer` (next to `last_execution_status`).
- `object_state` = object_id, object_name, watermark_column, watermark_epoch, watermark_ts, last_load_date,
  last_loaded_run_id, last_success_at, consecutive_failures, updated_at. `last_load_type` and `last_status` are
  dropped; the outcome of the last run is only in `object_config.last_execution_status`.
- `sql/metadata/05_rename_object_state_columns.sql` renames in place on an existing workspace (column mapping) and
  fills the missing epoch from `watermark_ts`.

**Why.** One place per fact, and names that say what the value is without reading the comment.

---

## ADR-030 – Slim object_config (with last execution + RELOAD) and execution_log
**Date:** 2026-12-27 · **Phase:** 4.5 · **Status:** Accepted

**Context.** object_config carried settings for layers that do not exist yet (bronze/silver/gold targets, retries,
regexes, options) and no view of what last happened to an object. execution_log had grown per-file stage detail
that is now in dq_results and object_state.

**Decision.**
- `object_config` = object_id, object_name, source_system, source_format, watermark_column, is_active, updated_at,
  delivery_mode, run_id, layer, last_execution_status — one row per object. Stage notebooks write layer = STAGE,
  run_id and last_execution_status (SUCCESS | FAILED = load crashed | ERROR = data-quality ERROR rule or rejected
  file). RELOAD is set by hand: the next run truncates the stage table, sets the watermark to 0 and reloads every
  archived file in delivery order.
- Everything else is derived in code (stage table from source_system, file name pattern, columns never loaded).
- `execution_log` = object_id, object_name, execution_id, run_id, layer, status, start_ts, end_ts, rows_inserted,
  rows_updated, rows_deleted.
- `total_records` now reconciles stage rows per batch and file with the `source_to_stage` results in dq_results
  (files loaded before the checks existed are reported, not failed).
- Existing workspace: `sql/metadata/04_slim_object_config_execution_log.sql` (column mapping + DROP COLUMNS, keeps
  rows and constraints).

**Consequences.** Bronze/silver settings come back as columns when those layers are built. A reload of customers
or orders ends as ERROR because the baseline holds deliberate duplicates (the unique rule catches them).

---

## ADR-029 – Delta column per table (SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE); error tables renamed; dq_logs
**Date:** 2026-12-27 · **Phase:** 4.5 · **Status:** Accepted

**Context.** The stage delta column was hard-coded to LASTMODIFIEDDATE in every notebook. Some sources are better
tracked by the system change time (SYSTEMMODIFIEDDATE). The error and notification tables were written by nothing
in the stage flow, and there was no one-line DQ summary per table and run.

**Decision.**
- The delta column is `object_config.watermark_column`, per table, one of `SYSTEMMODIFIEDDATE`, `LASTMODIFIEDDATE`
  (validated in code). Notebooks read it; `get_increment_stage` uses it.
- The watermark stays epoch seconds in `object_state.last_watermark_epoch`; the new
  `object_state.last_watermark_column` records which column it came from. If the configured column differs, the load
  stops before reading rows and prints the reset SQL (SYSTEMMODIFIEDDATE <= LASTMODIFIEDDATE, so mixing them could
  skip rows).
- `error_log` → `execution_error`, `notification_log` → `error_notification`. A failed stage task writes one
  `execution_error` row per problem (RUNTIME linked to its execution, FILE_VALIDATION, DATA_QUALITY per failed ERROR
  rule) and one `error_notification` row (status LOGGED; the job's on-failure email delivers it).
- New `dq_logs`: one summary per stage table per run (files, rows, rules passed / failed ERROR / failed WARN /
  skipped, `dq_status`).
- Both candidate delta columns get ERROR rules (not null, valid timestamp) in every table's rule set.
- Existing workspaces upgrade once with `sql/metadata/03_upgrade_metadata_v2.sql`; new ones get the layout from
  `01_create_metadata_tables.sql`.

**Consequences.** Switching a table's delta column is two UPDATEs plus a re-run (docs/stage-layer.md). Stage still
reads the landing volume (same files as S3).

---

## ADR-028 – Stage data quality: rules in the stage DDL scripts, checks in tests/, results in metadata
**Date:** 2026-12-23 · **Phase:** 4.5 · **Status:** Accepted

**Context.** Stage keeps data as delivered, but bad files, broken keys, orphans and lost rows must be caught at
the first layer, and the checks must be easy to read and change per table.

**Decision.**
- Rules are rows in `metadata.dq_rules`, written by a MERGE at the end of each stage DDL script (the script is the
  table's full rule set; run by hand like the DDL). Results go to `metadata.dq_results`, one row per rule per file
  or run. Both tables are in `01_create_metadata_tables.sql`.
- 16 rule types in 5 groups: HEADER (file name, not empty, header match/order), COLUMN (not_null, unique,
  accepted_values, relationships), ROW (SQL expression), TABLE (row_count, row_count_change, freshness),
  RECONCILIATION (source_to_stage, stage_to_source, sum_match, total_records).
- Checks live in `tests/schema` and `tests/validation`, run inside each stage notebook (`tests/dq.py`):
  header rules before the load, reconciliation per file after archiving (re-reading the archived file),
  the rest on the rows the run loaded.
- `unique` is on `<key> + LASTMODIFIEDDATE` (stage is append-only); `total_records` matches stage to
  `execution_log` per batch and file (older log rows from rebuilt tables are ignored).
- Severity: ERROR fails the task after results are saved (rows stay loaded); WARN only logs. The generator's
  known dirty rows are WARN (cleaned in Silver). A bad file goes to `error/` and stops the table for the run; a new
  column keeps the file in `raw/` with the ALTER to run.
- The job orders tables by relationships (parents first) and has no automatic retries (a retry would find the
  file archived and hide the failure).

**Consequences.**
- A new rule is one line in a DDL script plus running its MERGE; no code change.
- No `.cache()` (serverless), so a few counts are recomputed; small daily volumes make this cheap.
- A file rejected after later files of the same table arrived needs its watermark considered before a reload.

---

## ADR-027 – One Lakeflow job `daily_load`: delivery, then stage in two waves of 5
**Date:** 2026-12-23 · **Phase:** 7 · **Status:** Accepted

**Context.** The daily flow (deliver a day, load 10 stage tables) was run notebook by notebook. Free
Edition allows serverless compute only and at most 5 concurrently running job tasks per account.

**Decision.** One job, `daily_load`, defined as YAML in `jobs/daily_load.yml` and pasted through the
Jobs UI (*Edit as YAML*), no CLI or bundle deploy needed:
- `put_delivery_s3` first; then master data (5 tables) as wave 1; transactions (5 tables) as wave 2,
  each depending on all of wave 1.
- Job parameters `run_id = {{job.run_id}}` and `run_date = {{job.start_time.iso_date}}` are pushed to every
  notebook, so one run = one batch id across all tables.
- `put_delivery_s3`: `max_retries: 0` (serverless would otherwise auto-retry a refused delivery).
  Stage tasks: 1 retry after 60 s, 30 min timeout. Job: 2 h timeout, max 1 concurrent run, queueing on.
- `performance_target: STANDARD` (cheaper on the Free Edition quota; slower start-up).
- Daily schedule 06:30 America/Chicago, created paused. Failure e-mail to the owner.

**Consequences.**
- Adding a table = one DDL script, one notebook, one task block in the YAML.
- The job runs the notebooks from the Databricks Git folder, so the folder must be on the intended branch.
- The job definition is not deployed automatically; after a change to the YAML it is pasted again.

---

## ADR-026 – Source files = stage business columns; dated file names
**Date:** 2026-12-23 · **Phase:** 4.4e · **Status:** Accepted

**Decision.** A delivered file has exactly the business columns of its stage table – same names (UPPER CASE), same
order – and no LH columns: `SYSTEMMODIFIEDDATE` and `LASTMODIFIEDDATE` are delivered by the source; `cdc_op`,
`cdc_ts` and `loyalty_tier` are not. Deleted records are not delivered (deletes are handled in a later layer, so
`LH_DELETE_FLAG` stays false). Files are named `<object>_<YYYYMMDD>.<ext>`; a stage notebook loads every waiting file
of its table, oldest first. The simulator keeps its internal columns; `data_generator/source_layout.py` converts a
day when it is packaged, copying values unchanged.

**Why.** Stage processes what the source sends: when file and table columns are identical there is no hidden
mapping, and a new or missing column is visible immediately. Dated names keep every delivery distinct in `raw/`
and `archive/`.

**Trade-offs.** Files delivered before this change (`<object>.<ext>`, old columns) are still read correctly
(`stage_column_sources` keeps the old names as a fallback).

---

## ADR-025 – Stage: one notebook per table; get_increment_stage loads by delta column and watermark
**Date:** 2026-12-23 · **Phase:** 4.4d · **Status:** Accepted (replaces the single get_increment_stage notebook)

**Decision.** Each stage table has its own notebook (`notebooks/stage/<schema>/<table>.py`) with three visible
steps: read the source file into a DataFrame, call `get_increment_stage(spark, df, object_name, target_table,
delta_column, ...)`, move the file to `archive/`. `get_increment_stage` (`src/retail_insights/macros/stage.py`)
does only the incremental load: watermark from `object_state.last_watermark_epoch`, LH columns,
`WHERE epoch(delta column) > watermark`, append under a 5-digit batch, new watermark back to `object_state`.
Stage tables are created once by running `sql/stage/<schema>/<table>.sql` by hand in the SQL Editor; no notebook or
Python code runs DDL (metadata tables too: `sql/metadata/*.sql`). A new source column stops the load with the
`ALTER TABLE` to run.

**Why.** Each table can be read, run and debugged on its own, and the incremental rule is visible in one function.
DDL stays in individual SQL scripts because creating a table is a one-time step, not part of the daily load, and
a new table is just one more script + one more notebook - nothing generated, nothing to keep in sync.

**Trade-offs.** Ten notebooks repeat a few setup lines. File-name/format checks and `error/` routing are no longer
part of Stage (a notebook only reads its own `<table>.<ext>`). Running all tables in one go needs a Workflows job
(planned).

---

## ADR-024 – put_delivery_s3 writes S3 and the volume and keeps S3 in step; Stage never touches S3
**Date:** 2026-12-23 · **Phase:** 4.4 · **Status:** Accepted (replaces the S3 parts of ADR-022)

**Decision.** `notebooks/landing/put_delivery_s3` writes every delivery to `s3://<bucket>/raw/<system>/` and to the
same path in the landing volume. Before each delivery it applies the volume's `archive/` and `error/` moves to S3
(`mirror_moves`). The Stage models read only the volume and contain no S3 code. `pull_raw` was removed.

**Why.** Landing is filled by the delivery step, so Stage does one job: load from the volume. A delivery is in
Databricks as soon as it is in S3, and S3 stays a copy of the volume one step behind (caught up on the next delivery).

**Guard.** A day is not delivered while an earlier delivery waits in `raw/` of S3 or the volume (`overwrite = true` to force).

---

## ADR-023 – Row-level delta column watermark in Stage (epoch in object_state)
**Date:** 2026-12-23 · **Phase:** 4.4c · **Status:** Accepted

**Decision.** Besides loading only new files, `get_increment_stage` loads only rows whose delta column is
newer than the table's watermark: `unix_timestamp(LASTMODIFIEDDATE) > object_state.last_watermark_epoch`.
The delta column is `object_config.watermark_column` (`LASTMODIFIEDDATE` = source `updated_at`, all 10 tables).
The watermark is stored as epoch seconds (BIGINT) in `object_state.last_watermark_epoch`, moves after every
file, and is set (not GREATEST) so it always matches what the stage table holds: 0 for an empty or rebuilt table.
`execution_log` records `watermark_epoch_before/after` and `rows_filtered` per file.

**Why.** A re-sent or overlapping extract no longer duplicates rows in Stage; it is the standard
`WHERE delta_column > watermark` pattern. Epoch is a plain number: easy to compare, store and pass between tools.

**Trade-offs.** Rows that arrive late with an older `LASTMODIFIEDDATE` than the watermark are skipped
(the source's change date must increase). The generated data was checked: days 0–12 lose no rows.
A day delivered twice loads 0 rows the second time and creates no batch.

---

## ADR-022 – S3 sync from Databricks (boto3 + secret scope), no CloudShell
**Date:** 2026-12-22 · **Phase:** 4.4 · **Status:** Accepted – S3 → volume pull superseded by ADR-024

**Decision.** `notebooks/landing/put_delivery_s3` generates each day straight into `s3://…/raw/<system>/`, and
`get_increment_stage` copies new S3 `raw/` files into the volume before the load and applies the
`archive/` / `error/` moves to S3 after it (`framework/s3_bridge.py`). Both use `boto3` with an IAM access
key limited to the one bucket, stored once in the Databricks secret scope `aws` through hidden prompts
(`setup_aws_secret`). CloudShell and the Databricks personal access token are no longer needed.

**Why.** One place to run the pipeline. Free Edition serverless can reach S3 (tested) but cannot use an
external location, so a bucket-scoped key in a secret scope is the simplest secure option; on a paid
workspace this becomes an external location / UC service credential and the key goes away.

---

## ADR-021 – Remove customers.loyalty_tier; per-object excluded_columns
**Date:** 2026-12-22 · **Phase:** 4.4 · **Status:** Accepted

**Decision.** `loyalty_tier` is removed from the data model. `metadata.object_config.excluded_columns`
(ARRAY<STRING>) lists source columns that are never loaded; customers has `[loyalty_tier]`. Stage drops them
on load (they never reach bronze / silver / gold), and `get_increment_stage` drops an excluded column from an
existing stage table in place (Delta column mapping, metadata-only), so loaded rows and batches are kept.
The data generator no longer produces the column; its random draw is kept so seeded deliveries stay identical
to those already landed, minus that column.

**Why.** Archived files are the source's record and are never rewritten, yet they still contain the column.
Excluding it in metadata removes it from the platform without touching history, works for any future column
the business retires, and keeps the code generic (no hard-coded column names).

---

## ADR-020 – S3 as source: system-of-record folders, dated archive/error, CloudShell sync
**Date:** 2026-12-22 · **Phase:** 4.4 · **Status:** Accepted – S3 sync part superseded by ADR-022 (CloudShell tools removed)

**Decision.** The bucket layout is `raw/<system>/<object>.<ext>` (e.g. `raw/salesforce/customers.csv`),
`archive/<system>/YYYY/MM/DD/` and `error/<system>/YYYY/MM/DD/`, dated by the processing date; a name clash
on the same day gets a time suffix. A delivery's archive path is its identity (`LH_SOURCE_FILE_PATH`,
`execution_log.source_file`). File checks become: name `<object>.<ext>` for an object of that system folder,
configured format, not empty. The volume mirrors the bucket file-for-file through
`scripts/s3_volume_sync.py` (Databricks Files API, run in CloudShell); zip uploads to the volume and the
extract notebook are removed. Supersedes the folder layout of ADR-017/019.

**Why.** S3 is the source of truth and should look like a real landing zone: one folder per system of
record, files as the systems drop them. An external location/volume is the production design, but Free
Edition does not support custom storage locations, so a free CloudShell sync keeps the same paths with no
code difference (`landing_root` only).

---

## ADR-019 – Incremental deliveries only (no load_type=full, no FULL_SNAPSHOT)
**Date:** 2026-12-22 · **Phase:** 4.4 · **Status:** Accepted

**Decision.** Landing has one folder type: `raw/<source>/<object>/load_type=incremental/load_date=…/`.
The baseline (2025-12-31) is the first incremental delivery and holds every row. The FULL_SNAPSHOT
delivery mode, file check 9, `LH_LOAD_TYPE` and `object_state.last_full_load_date` are removed;
file check 6 rejects any other `load_type` folder. Supersedes the FULL_SNAPSHOT part of ADR-014 and
the `LH_LOAD_TYPE` part of ADR-018.

**Why.** All ten sources deliver CDC feeds, so a second folder type and mode only added code paths,
checks and columns that never vary. One layout is simpler to operate and explain.

---

## ADR-018 – UPPER CASE stage headers; file lineage LH columns
**Date:** 2026-12-22 · **Phase:** 4.4 · **Status:** Accepted

**Decision.** Every stage column name is UPPER CASE (`LH_ROW_ID`, `CUSTOMER_ID`, `LASTMODIFIEDDATE`);
source names are matched case-insensitively. Three LH columns are added after `LH_DELIVERY_MODE`:
`LH_SOURCE_FILE_PATH` (the file's `raw/...` path), `LH_LOAD_DATE` and `LH_LOAD_TYPE`. A file is
pending when the table holds no rows with its path, so a rebuilt table catches up from `archive/`;
`through_load_date` replays history so each original run keeps its own batch.

**Why.** One naming convention across all stage tables. Row-level file lineage: one batch can hold
several files, so `LH_BATCH_ID` alone cannot point at the file. `LH_LOAD_TYPE` lets bronze tell rows
from a FULL file apart (delete detection); `LH_LOAD_DATE` orders and partitions the changes.

---

## ADR-017 – Archive after load; files keep their raw/ identity; failures stay in raw/
**Date:** 2026-12-22 · **Phase:** 4.4 · **Status:** Accepted

**Decision.** After each stage load, files whose load SUCCEEDED move `raw/` → `archive/` (same
sub-path, S3 mirrored from CloudShell). `execution_log.source_file` always holds the `raw/...` path,
so a file is recognised as loaded wherever it sits. A file that fails after retries stays in `raw/`
and is the only pending file on the next run. Rebuilds read `raw/` + `archive/`. A run that loads
nothing releases its batch id. Daily deliveries are produced by `data_generator.delivery`.

**Why.** `raw/` then means "waiting to be loaded", which makes the next run's work and any backlog
visible at a glance; recovery needs no manual bookkeeping (fix the file, rerun); archived files
remain the replayable source for rebuilds; batch numbers stay gap-free and only exist for runs that
loaded records.

---

## ADR-016 – Stage business column standard (LASTMODIFIEDDATE / SYSTEMMODIFIEDDATE, no CDC columns)
**Date:** 2026-12-21 · **Phase:** 4.3 · **Status:** Accepted

**Decision.** Every stage table renames `updated_at` to `LASTMODIFIEDDATE`, adds
`SYSTEMMODIFIEDDATE` (source `cdc_ts`, else `updated_at`) directly before it, and drops the
source CDC columns `cdc_op` and `cdc_ts`. Applied in the stage load; source files are unchanged.

**Why.** One naming convention for audit timestamps across all source systems, matching the
familiar Salesforce pair `LastModifiedDate` / `SystemModstamp`. The CDC columns are pipeline
metadata, not business data: their information is kept in the LH columns (`LH_DELETE_FLAG`,
`LH_SRC_CHANGE_DTS`) and in `SYSTEMMODIFIEDDATE`, so nothing is lost by removing them.

**Note.** Stage is no longer byte-for-byte "as delivered" for these columns; every other business
column still is. Renames/drops are not additive, so setup rebuilds the tables and the load refills them.

---

## ADR-015 – 5-digit batch ids for LH_BATCH_ID
**Date:** 2026-12-21 · **Phase:** 4.3 · **Status:** Accepted

**Decision.** `LH_BATCH_ID` is an INT batch number from a new `metadata.batch_log` table
(10001, 10002, …), allocated once per pipeline run **that has new records** (no new files → no
batch id) and mapped there to the run id. New rows are appended under the new batch; rows of
earlier batches are never replaced (only an explicit `reload_all` rebuilds a table). The same
number is written to `execution_log.batch_id`. Allocation is idempotent per run, numbers are
never reused, and the allocator refuses to go past 99999.

**Why.** A short, sequential batch number is readable in reconciliations and support tickets
("batch 10042") and sorts in load order; long job run ids / UUIDs stay available through
`batch_log` for lineage. Changing the type from STRING to INT is not additive, so the setup
notebook rebuilds stage tables whose LH types differ and the load refills them.

---

## ADR-014 – Stage schema per system of record; one delivery mode per table
**Date:** 2026-12-21 · **Phase:** 4.3 · **Status:** Accepted (supersedes the single `stage` schema of ADR-011)

**Decision.** Stage tables live in `retail_insights.stage_<system_of_record>` (e.g.
`stage_salesforce.customers`, `stage_oracle_xstore.orders`); tables from the same system share a
schema, table names stay the object names. Every table has exactly one delivery mode in
`object_config.delivery_mode`: `INCREMENTAL` (baseline + CDC changes, rows accumulate within the
run) or `FULL_SNAPSHOT` (every delivery replaces the table; only `load_type=full` files accepted,
enforced by file check 9). `LH_DELIVERY_MODE` therefore has one value per table.

**Why.** Grouping by system of record mirrors how source ownership, access and onboarding are
managed (one schema to grant per source team); one mode per table makes the Bronze merge rule
unambiguous per table. All 10 current feeds are CDC, so all are INCREMENTAL.

**Migration.** New schemas and tables created from config, loaded (an empty stage table is
always rebuilt from every valid file), validated against the manifest, then the old `stage`
schema dropped.

---

## ADR-013 – Stage load: per-file executions, overwrite-then-append per run
**Date:** 2026-12-21 · **Phase:** 4.3 · **Status:** Accepted (validated)

**Decision.** Each valid file is one `run_object_load` call (one `execution_log` row, retries,
state update). Files are read as delivered (all STRING), the LH columns are added in front, and
the stage table is replaced atomically by the run's first file (`writeTo().overwrite(true)`) and
appended to by the rest. Already-loaded files are found from `execution_log` (STAGE, SUCCEEDED).

**Why.** Per-file logging gives exact lineage (`LH_BATCH_ID` + `execution_log.source_file`) and
file-level reruns; STRING columns mean Stage never rejects or alters source values (typing and
quality rules belong to Bronze/Silver); overwrite-then-append keeps Stage equal to one batch.

**Validated.** 65/65 files SUCCEEDED, 66,241 rows and 43 delete flags, all 10 objects equal to
the generator manifest; customers FULL 2,005 (`LH_ROW_ID` 1–2005) + INCREMENTAL 166.

---

## ADR-012 – File checks in Python on the volume; S3 kept in step from CloudShell
**Date:** 2026-12-21 · **Phase:** 4.2 · **Status:** Accepted – S3 sync part superseded by ADR-022 (CloudShell tools removed); validated

**Decision.** The 8 file checks run in plain Python (`framework/landing.py`) over the landing
volume, before any Spark read. Every failed rule is reported (not just the first) as one
`error_log` row (`FILE_VALIDATION`, `FILE_CHECK_<n>`, `layer = STAGE`); the file moves to
`error/<same sub-path>` and one notification is logged per object. The notebook defaults to
`dry_run = true`. Because Free Edition cannot write to S3, it prints the matching `aws s3 mv`
commands, which are applied in AWS CloudShell.

**Why.** File checks only need names, folders and sizes, so they are fast, testable without Spark
(unit tests reproduce all 5 generated bad files) and cannot be confused by bad content. Moving a
rejected file out of `raw/` makes reruns idempotent: it is never checked or logged twice.

**Validated.** Dry run 70 / 65 / 5; real run moved 5 files and wrote 5 error_log rows + 5
notifications; rerun 65 / 65 / 0 with no new rows; S3 `raw/` 65 and `error/` 5 after CloudShell.

---

## ADR-011 – Stage layer between landing and Bronze
**Date:** 2026-12-21 · **Phase:** 4.1 · **Status:** Accepted (revised)

**Decision.** Add schema `retail_insights.stage` with one table per object holding only the
current delivery. Nine LH columns come **first** — `LH_ROW_ID`, `LH_BATCH_ID`,
`LH_SOURCE_ROW_NUM`, `LH_SOURCE_SYSTEM`, `LH_SOURCE_FILE_NAME`, `LH_SRC_CHANGE_DTS`,
`LH_DELETE_FLAG`, `LH_DELIVERY_MODE`, `LH_LOADED_DTS` — followed by the business columns as
delivered (`STRING`, source order). `object_config` gains `delivery_mode` (FULL / INCREMENTAL),
`stage_table` and `change_ts_columns`; `source_system` now names the real system of record per
object (SALESFORCE, WORKDAY, SAP_S4HANA, SAP_ARIBA, ORACLE_XSTORE, ADYEN, MANHATTAN_WMS,
SALESFORCE_MC).

**Key choices.**
- `LH_ROW_ID` is a record sequence (1..N) within each load; `LH_BATCH_ID` identifies the run.
- `LH_DELETE_FLAG` defaults to false and is true only for source deletes (`cdc_op = D`).
- `LH_SOURCE_FILE_NAME` holds the source feed / object name (customers, products, orders …); the
  physical file name per batch is kept in `metadata.execution_log.source_file`.
- `LH_LOADED_DTS` is the current timestamp at load.
- Two delivery modes: FULL snapshot and INCREMENTAL (CDC deletes travel as flagged rows).
- Stage columns are generated from the landing files; drift columns are appended at the end so the
  LH block never moves.
- Business columns already include keys, `created_at` / `updated_at` and `cdc_op` / `cdc_ts`, so no
  extra business columns are added in Stage.

**Revision.** First version put LH columns last, used a hash for `LH_ROW_ID` and had a separate CDC
mode; changed on review. Stage tables were empty, so they were dropped and recreated.

**Why.** Stage gives a queryable, auditable copy of each delivery before any business logic, so
Bronze can be rebuilt from Stage/archive and every row traces back to its system, file and line.

---

## ADR-010 – Metadata-driven framework
**Date:** 2026-12-21 · **Phase:** 3 · **Status:** Accepted

**Decision.** Five Delta metadata tables in `retail_insights.metadata` (`object_config`,
`object_state`, `execution_log`, `error_log`, `notification_log`) and a Python package
`retail_insights.framework` whose `run_object_load()` wraps every load with execution logging,
exponential-backoff retries, error logging, watermark updates and notifications.

**Key choices.**
- UUID string ids (not identity columns) so rows can be written from any task in parallel.
- Two watermarks: `last_processed_load_date` (which file folders are done) and
  `last_watermark_value` (max `cdc_ts` loaded). Both only advance on success, via `greatest()`.
- Parameterised `spark.sql(..., args=...)` for every metadata write (no string-built values).
- Config seeded with an idempotent `MERGE`; state rows inserted only if missing, so re-seeding
  never resets progress.
- Informational PK/FK constraints document the model; the framework guarantees integrity.

**Why.** Adding an object is a config change, not new code; every run is auditable and
restartable; the same code path serves Bronze, Silver and Gold.

**Validated 2026-12-21** on Databricks serverless from the Git folder: 5 tables created, 10 objects
seeded with state; smoke test 11/11 checks passed (success, replay without watermark regression,
skip, 3-attempt failure with 2 WARNING + 1 CRITICAL errors and 1 notification, recovery).

---

## ADR-009 – Run notebooks from a Databricks Git folder
**Date:** 2026-12-21 · **Phase:** 2 · **Status:** Accepted

**Decision.** The repository is linked to Databricks as a Git folder
(`/Users/<me>/retail-insights-data-platform`) using an OAuth-linked GitHub credential via the
Databricks GitHub App. Notebooks are edited in VS Code or Databricks, committed to `feature/*`, and
run from the Git folder. No notebooks are imported by hand.

**Why.** One source of truth for code, reviewed through pull requests; no PATs to rotate or leak.

**Note.** The older June 2026 credential could not access the new private repo; a new linked
credential replaced it as the GitHub default.

---

## ADR-008 – Synthetic source data with CDC and deliberate defects
**Date:** 2026-12-21 · **Phase:** 2 · **Status:** Accepted

**Decision.** A seeded Python generator (pandas, numpy, pyarrow; no Faker) produces a 2025 full load
and 7 daily CDC files per entity. Incremental files carry `cdc_op` (I/U/D) and `cdc_ts`; updates and
deletes carry full row images. Formats are mixed per entity (CSV, JSON Lines, Parquet). Known
row-level and file-level defects are injected and catalogued in `_metadata/`.

**Why.** Deterministic data makes every later phase testable against known numbers. CDC with
after-images mirrors common database extracts and drives the MERGE / SCD logic. Known defects give
Bronze file validation and Silver data-quality rules something concrete to prove.

**Delivery.** Files go to S3 first (system of record) and are mirrored into the landing volume as one
zip, unpacked by `notebooks/landing/01_extract_landing_zip.py`. The S3 console flattens folders
when files are added individually, so the zip is copied to S3 from AWS CloudShell (free, no extra
billable services) with `aws s3 cp --recursive`, which preserves the partition layout.

**Validated 2026-12-21.** 70 files in S3 and in the volume; full-load row counts match for all 10
entities; orders CDC I/U/D counts match for all 7 days.

---

## ADR-007 – Route invalid files to `error/`, loaded files to `archive/`
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** Before loading, each file is checked for a valid name (`<entity>_<YYYYMMDD>.<ext>`),
a real date that matches its `load_date=` folder, a valid `load_type=`, the expected format and a
non-zero size. Files that fail any check move to `error/<same sub-path>` and are logged in
`metadata.error_log`. Files loaded successfully move to `archive/<same sub-path>`. Files whose load
fails at runtime stay in `raw/` for retry.

**Why.** Bad files are quarantined instead of silently archived, so they are easy to find, fix and
replay, and `archive/` only ever contains data that is actually in Bronze. Keeping the original
sub-path preserves lineage. Row-level issues are handled separately in Silver so one bad row never
quarantines a whole file.

---

## ADR-006 – S3 bucket configuration
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** One private bucket, `praveen-retail-insights-raw-400399` in `us-east-2`: ACLs disabled,
Block all public access on, versioning on, SSE-S3 encryption, and lifecycle rule
`expire-noncurrent-versions-30d` (noncurrent versions deleted after 30 days, expired delete markers
removed, incomplete multipart uploads aborted after 7 days). Layout: `raw/<source>/<entity>/`, `archive/` and `error/`.

**Why.** Versioning gives recovery from accidental overwrites; the lifecycle rule caps the cost of
keeping old versions. SSE-S3 provides encryption at rest with no KMS charges.

---

## ADR-005 – main / dev / feature branching
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** Use `main` (stable), `dev` (integration) and `feature/*` branches. Work is committed
on feature branches, merged into `dev` by pull request, and promoted to `main` by pull request.
See [`branching-strategy.md`](branching-strategy.md).

**Note.** The foundation was first pushed directly to `main`. It was removed from `main`, which now
holds only an empty `Initial commit`; `dev` and feature branches are built on that commit so pull
requests into `main` share history. Code reaches `main` only by pull request from `dev`.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
