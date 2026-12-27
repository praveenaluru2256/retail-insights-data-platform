# Retail Insights Data Platform

An end-to-end, enterprise-style retail data engineering and analytics platform built on
**AWS S3**, **Databricks (Unity Catalog, Delta Lake, PySpark, Databricks SQL, Workflows)**,
**GitHub**, and **Power BI**.

It follows the **Medallion Architecture** (Landing → Bronze → Silver → Gold) and is driven by a
**metadata-driven framework**: one set of reusable PySpark functions processes every table based on
rows in metadata tables, instead of one hardcoded pipeline per table.

> Status: **Phase 5 – Stage → Bronze** (MERGE with CDC; see [docs/bronze-layer.md](docs/bronze-layer.md))

---

## Architecture

```
 ┌──────────────────────┐     ┌──────────────────────────┐
 │ Python data generator│────▶│ AWS S3  (system of record)│  raw CSV / JSON / Parquet
 │ (historical + daily) │     │ raw/<source>/<entity>/... │  full + incremental files
 └──────────────────────┘     └────────────┬─────────────┘
                                           │ upload / mirror
                                           ▼
 ┌─────────────────────────────────────────────────────────────────────────┐
 │ Databricks  ·  Unity Catalog: retail_insights                            │
 │                                                                           │
 │  landing.raw_files ─▶ stage ─▶ bronze ─▶ silver ─▶ gold ─▶ views/aggs       │
 │                                                                           │
 │  metadata: object_config · object_state · execution_log · execution_error · │
 │           error_notification · batch_log · delivery_log · dq_rules ·        │
 │           dq_results · dq_logs                                              │
 │                                                                           │
 │  Orchestration: Databricks Workflows (Jobs)                               │
 └───────────────────────────────────────────────┬───────────────────────────┘
                                                 ▼
                                      Power BI semantic model + dashboards
```

| Layer | Schema | Purpose |
|---|---|---|
| Landing | `retail_insights.landing` | Raw source files (Volume `raw_files`), same files and folders as S3 |
| Stage | `retail_insights.stage_<system>` (e.g. `stage_salesforce`) | One schema per system of record; one table per object with one delivery mode; LH columns + business columns as delivered |
| Bronze | `retail_insights.bronze` | One row per business key (latest version), MERGE with CDC from stage batches, soft deletes |
| Silver | `retail_insights.silver` | Cleansed, deduplicated, standardized, business rules applied |
| Gold | `retail_insights.gold` | Star schema: facts, dimensions (SCD1/SCD2), aggregates |
| Metadata | `retail_insights.metadata` | Metadata framework tables |

See [`docs/architecture.md`](docs/architecture.md), [`docs/source-data-model.md`](docs/source-data-model.md), [`docs/metadata-framework.md`](docs/metadata-framework.md) and [`docs/decisions.md`](docs/decisions.md).

---

## Technology stack

| Area | Technology |
|---|---|
| Data lake storage | AWS S3 |
| Processing | Databricks (serverless), PySpark, Databricks SQL |
| Storage format | Delta Lake |
| Governance | Unity Catalog |
| Orchestration | Databricks Workflows |
| Version control | GitHub |
| BI | Power BI |

---

## Retail datasets

Customers · Products · Stores · Orders · Order Items · Payments · Inventory · Returns · Suppliers · Promotions

---

## Repository structure

```
retail-insights-data-platform/
├── config/
│   ├── environments/        # per-environment settings (dev.yaml) – no secrets
│   └── objects/             # per-table ingestion config (seeds metadata.object_config)
├── data_generator/          # Python scripts that generate realistic retail source files
├── docs/                    # architecture, decisions log, design document
├── jobs/                    # Databricks Workflows job definitions (JSON/YAML)
├── notebooks/
│   ├── landing/             # put_delivery_s3 (S3 + volume), setup_aws_secret
│   └── stage/<schema>/      # one notebook per stage table, e.g. stage_salesforce/customers.py
├── powerbi/                 # semantic model notes, DAX measures, report screenshots
├── sql/
│   ├── setup/               # catalog, schemas (incl. 8 stage_<system> schemas), volume
│   ├── metadata/            # metadata table DDL (9 tables, incl. dq_rules + dq_results) + seed data
│   └── stage/<schema>/<table>.sql   # one DDL file per stage table (10) + its data-quality rules (MERGE)
├── src/
│   └── retail_insights/
│       ├── framework/       # building blocks: config, file checks, DataFrame load, batch log, logging, S3
│       └── macros/          # reusable functions the models call, e.g. get_increment_stage('<table>')
├── tests/
│   ├── dq.py                # data-quality runner the stage notebooks call
│   ├── schema/              # header, column (not_null, unique, accepted_values, relationships), row, table checks
│   └── validation/          # reconciliation: source -> stage, stage -> source, sums, total records
├── .env.example             # placeholder environment variables
└── .gitignore
```

---

## Setup

### Prerequisites
- Databricks workspace with Unity Catalog (this project uses Databricks Free Edition on AWS)
- AWS account with access to S3 (console access is enough)
- GitHub account
- Power BI Desktop (later phases)

### Step 1 – Create the Unity Catalog structure
1. Open Databricks → **SQL Editor**.
2. Select the **Serverless Starter Warehouse**.
3. Run [`sql/setup/01_create_catalog_schemas.sql`](sql/setup/01_create_catalog_schemas.sql).
4. The validation query at the end should return the `bronze`, `default`, `gold`, `landing`, `metadata`,
   `silver` schemas, the 8 `stage_<system>` schemas and the `raw_files` volume.

All DDL is plain SQL, run **by hand, once, in the SQL Editor** – no notebook or Python code creates or alters tables.
Run order for a fresh environment (all files are safe to re-run):

| # | File | Creates |
|---|---|---|
| 1 | `sql/setup/01_create_catalog_schemas.sql` | catalog, layer schemas, 8 stage schemas, landing volume |
| 2 | `sql/metadata/01_create_metadata_tables.sql` | object_config, object_state, execution_log, execution_error, error_notification, batch_log, delivery_log, dq_rules, dq_results, dq_logs |
| 3 | `sql/metadata/02_seed_object_config.sql` | the 10 source objects + their STAGE state rows |
| 4 | `sql/stage/<schema>/<table>.sql` | one stage table per file + its data-quality rules – run each file on its own (10 files) |
| 5 | `sql/bronze/<table>.sql` | one bronze table per file + its data-quality rules (10 files) |

**Adding a new table later:** add one row to `02_seed_object_config.sql` (run it), add
`sql/stage/<schema>/<table>.sql` (run it), and copy one stage notebook (change its 4 settings at the top).
**Changing a table:** edit its DDL script and run the matching `ALTER TABLE` yourself. A stage notebook stops with a
clear message if the source sends a column the table does not have.

### Step 2 – Create the S3 bucket
Follow [`docs/setup-s3.md`](docs/setup-s3.md): private, versioned, SSE-S3 encrypted bucket in
`us-east-2` with a `raw/retail_pos/<entity>/` folder per dataset and a 30-day noncurrent-version
lifecycle rule.

---

## Branching

`main` (stable) ← `dev` (integration) ← `feature/*` (work). All changes go through pull requests.
See [`docs/branching-strategy.md`](docs/branching-strategy.md).

### Step 3 – Link the repo to Databricks (Git folder)
1. Databricks → **Settings → Linked accounts → Add Git credential** → GitHub → **Link Git account** → authorize.
2. Workspace → Home → **Create → Git folder** →
   `https://github.com/praveenaluru2256/retail-insights-data-platform.git`.
3. Open the Git folder → branch selector → switch to the current `feature/*` branch.
4. Notebooks run straight from the repo; use **Pull** in the Git dialog after pushing from VS Code.

### Step 4 – Source data in S3
Each day's source files are generated by `notebooks/landing/put_delivery_s3` (Step 7) into the bucket's
`raw/<system>/` folders **and** the landing volume's `raw/<system>/` folders; the Stage models read the volume.
See [`data_generator/README.md`](data_generator/README.md) and [`docs/s3-volume-sync.md`](docs/s3-volume-sync.md).

### Step 5 – Create the metadata and stage tables
In the SQL Editor run, one at a time: `sql/metadata/01_create_metadata_tables.sql`,
`sql/metadata/02_seed_object_config.sql`, then each `sql/stage/<schema>/<table>.sql` (see the table in Step 1).
Each stage script ends with a MERGE that writes the table's data-quality rules to `metadata.dq_rules`.

### Step 6 – Stage layer: one notebook per table (Phase 4)
Each stage table has its own notebook, e.g. `notebooks/stage/stage_salesforce/customers.py`:

```python
df = spark.read.option("header", True).csv(SOURCE_PATH)              # 1. read the source file
result = get_increment_stage(spark, df, object_name="customers",       # 2. insert rows with
             target_table="retail_insights.stage_salesforce.customers", #    LASTMODIFIEDDATE > watermark,
             delta_column="LASTMODIFIEDDATE", ...)                      #    update object_state
archive_file(cfg, SOURCE_PATH, archive_rel)                             # 3. move the file to archive/
```

`get_increment_stage` (`src/retail_insights/macros/stage.py`) is the one reusable function: it takes the table's
delta column from `metadata.object_config.delta_column` (**SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE**, per
table), reads the watermark from `metadata.object_state.watermark`, adds the LH columns, keeps only rows
whose delta column (epoch milliseconds) is above the watermark, inserts them under a 5-digit batch id, and stores the
new watermark and its column (`object_state.delta_column`). A failure writes `metadata.execution_error`; a failed task
writes one `metadata.error_notification` row (the job's on-failure email delivers it). See [`docs/stage-layer.md`](docs/stage-layer.md).

**Data quality.** Around the load, the notebook checks each file (name, not empty, columns – a bad file goes to
`error/`), reconciles it after archiving (source → stage, stage → source, sums), then runs the column, row and
table rules on the rows it loaded (`not_null`, `unique`, `accepted_values`, `relationships`, expressions,
row count, freshness, total records). Results → `metadata.dq_results`, one summary per table and run →
`metadata.dq_logs`; a failed `ERROR` rule fails the task,
`WARN` is logged. See [`docs/data-quality.md`](docs/data-quality.md).

### Step 7 – Daily delivery, archive and recovery (Phase 4.4)
All in Databricks:

0. One-time: an IAM user limited to the bucket + access key (AWS console, IAM is free), stored with
   `notebooks/landing/setup_aws_secret` (hidden prompts → secret scope `aws`). See [`docs/s3-volume-sync.md`](docs/s3-volume-sync.md).
1. `notebooks/landing/put_delivery_s3` → generates the next day into `s3://<bucket>/raw/<system>/<object>_<YYYYMMDD>.<ext>`
   and the same path in the volume `/Volumes/retail_insights/landing/raw_files/raw/...`.
2. Run the stage notebook of each table in `notebooks/stage/<schema>/` → each loads its new rows and moves its
   file to `archive/<system>/YYYY/MM/DD/` in the volume. No S3 here.
3. Check `metadata.object_state` (watermarks) and `metadata.batch_log`.
4. The next `put_delivery_s3` first applies those archive/error moves to S3, then delivers the new day.

### Step 8 – Daily job `daily_load` (Lakeflow Jobs)
Steps 1–2 above run as one job, defined in [`jobs/daily_load.yml`](jobs/daily_load.yml):

```
put_delivery_s3 ──► suppliers, stores, promotions, customers
suppliers ──► products            customers + stores + promotions ──► orders
stores + products ──► inventory   orders + products ──► order_items ──► returns (+ customers)
orders ──► payments
```

- **Create / update:** Jobs & Pipelines → `daily_load` → ⋮ → *Edit as YAML* → paste the file → Save.
- **Parameters:** `run_id = {{job.run_id}}` (all 10 tables of a run share one 5-digit batch) and
  `run_date = {{job.start_time.iso_date}}` (archive folder date).
- **Parents before children:** each table waits for the tables its `relationships` rules check; never more than
  4 tasks at once (Free Edition limit: 5).
- **No automatic retries:** a refused delivery or a failed `ERROR` data-quality rule would fail again or be hidden
  (the file is already archived); look at `metadata.dq_results`, fix, then *Repair run*.
- **Schedule:** 06:30 America/Chicago, created **paused** – turn it on under *Schedules & Triggers*.
- **Failure email** to the job owner. Compute: serverless, *Performance optimized* off (standard).
- **Run order before the job runs:** pull the branch into the Databricks Git folder (the tasks run the notebooks from it).

### Step 9 – Bronze job `bronze_load` (separate)
[`jobs/bronze_load.yml`](jobs/bronze_load.yml) runs the 10 notebooks in `notebooks/bronze/` (same parent-before-child
order, paused schedule 07:30). Each table MERGEs every stage batch it has not merged yet into `bronze.<table>`:
one row per business key, `LH_OPERATION_CHANGE` = INSERT / UPDATE / DELETE, soft deletes (`LH_IS_DELETED`), a watermark
per table in `object_state` (layer BRONZE), then 7 data-quality checks. Details: [docs/bronze-layer.md](docs/bronze-layer.md).

### Local development
```bash
pip install -r requirements-dev.txt
```

---

## Security

- No credentials, tokens, account keys or `.databrickscfg` are ever committed.
- Secrets live in local environment variables or Databricks secret scopes only.
- `.env.example` contains placeholders; copy it to `.env` (git-ignored) for local use.

---

## Project phases

| Phase | Scope | Status |
|---|---|---|
| 1 | Project foundation: architecture, S3 + Unity Catalog design, repo | Done |
| 2 | Source data generation (historical + incremental) | Done |
| 3 | Metadata-driven framework | Done |
| 4.1 | Stage design: schema, delivery modes, LH columns, stage tables | Done |
| 4.2 | File discovery and validation, bad files → `error/` | Done |
| 4.3 | Landing → Stage load (FULL / INCREMENTAL / CDC) | Done |
| 4.4 | Daily deliveries, archive, reruns and recovery | Done |
| 4.5 | Stage data quality + reconciliation (`dq_rules`, `dq_results`, `tests/`) | Done |
| 5 | Stage → Bronze: MERGE with CDC per stage batch, soft deletes, LH flags, `bronze_load` job | Done |
| 6 | Silver: cleansing, SCD Type 1 / Type 2, self-healing (retry failed records) | Planned |
| 7 | Gold: facts, dimensions, views and aggregates | Planned |
| 7 | Orchestration: Databricks Workflows, retries, notifications | Landing + Stage done (`daily_load`) |
| 8 | Power BI semantic model and dashboards | Planned |
| 9 | Design document and portfolio write-up | Planned |
