# Retail Insights Data Platform

An end-to-end, enterprise-style retail data engineering and analytics platform built on
**AWS S3**, **Databricks (Unity Catalog, Delta Lake, PySpark, Databricks SQL, Workflows)**,
**GitHub**, and **Power BI**.

It follows the **Medallion Architecture** (Landing → Bronze → Silver → Gold) and is driven by a
**metadata-driven framework**: one set of reusable PySpark functions processes every table based on
rows in metadata tables, instead of one hardcoded pipeline per table.

> Status: **Phase 6–7 – Silver and Gold** (typed SCD1 / SCD2 silver with self-healing, star schema + KPI views; see
> [docs/silver-layer.md](docs/silver-layer.md) and [docs/gold-layer.md](docs/gold-layer.md))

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
| Bronze | `retail_insights.bronze_<system>` | One row per business key (latest version), MERGE with CDC from stage, soft deletes, md5 key / row hashes |
| Silver | `retail_insights.silver_<system>` | Typed and cleaned, business columns and rules, SCD2 (customers, products, stores) / SCD1, quarantine with automatic retry |
| Gold | `retail_insights.gold` | Star schema for Power BI: 6 dimensions, 4 facts (tables) + 8 KPI views |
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
| 1 | `sql/setup/01_create_catalog_schemas.sql` | catalog, 8 stage / bronze / silver schemas each, gold, metadata, landing volume |
| 2 | `sql/metadata/01_create_metadata_tables.sql` | object_config, object_state, execution_log, execution_error, error_notification, batch_log, delivery_log, dq_rules, dq_results, dq_logs, silver_quarantine |
| 3 | `sql/metadata/02_seed_object_config.sql` | the 10 source objects (STAGE, BRONZE, SILVER rows) and the 10 gold tables (GOLD rows) + their state rows |
| 4 | `sql/stage/<schema>/<table>.sql` | one stage table per file + its data-quality rules – run each file on its own (10 files) |
| 5 | `sql/bronze/bronze_<system>/<table>.sql` | one bronze table per file + its data-quality rules (10 files) |
| 6 | `sql/silver/silver_<system>/<table>.sql` | one silver table per file + its data-quality rules (10 files) |
| 7 | `sql/gold/<table>.sql` | one gold dimension or fact per file + its data-quality rules (10 files) |
| 8 | `sql/gold/views/<view>.sql` | the KPI views (8 files; after the gold tables) |

Every script is complete on its own: it holds the full `CREATE ... IF NOT EXISTS` with all columns, constraints,
clustering and table properties (Change Data Feed on bronze and silver), then its data-quality rules as a `MERGE`.
Running the files in this order in an empty workspace builds everything end to end - no extra `ALTER` scripts - and
running them again changes nothing (no duplicate tables, config rows or rules).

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

### Step 8 – Three separate jobs (Lakeflow Jobs)

| Job | File | Tasks | Schedule (paused) |
|---|---|---|---|
| `landing_load` | [`jobs/landing_load.yml`](jobs/landing_load.yml) | `put_delivery_s3`: next day's files → S3 `raw/` + landing volume | 06:00 |
| `stage_load` | [`jobs/stage_load.yml`](jobs/stage_load.yml) | 10 stage tables (landing volume → `stage_<system>.<table>`) | 06:30 |
| `bronze_load` | [`jobs/bronze_load.yml`](jobs/bronze_load.yml) | 10 bronze tables (stage → `bronze_<system>.<table>`) | 07:30 |
| `silver_load` | [`jobs/silver_load.yml`](jobs/silver_load.yml) | 10 silver tables (bronze → `silver_<system>.<table>`) | 08:30 |
| `gold_load` | [`jobs/gold_load.yml`](jobs/gold_load.yml) | 6 dimensions, then 4 facts (silver → `gold`) | 09:30 |

Stage, bronze and silver tasks run parents before children:

```
suppliers, stores, promotions, customers   first
suppliers ──► products            customers + stores + promotions ──► orders
stores + products ──► inventory   orders + products ──► order_items ──► returns (+ customers)
orders ──► payments
```

- **Create / update:** Jobs & Pipelines → the job (or *Create → Job*) → ⋮ → *Edit as YAML* → paste the file → Save.
- **Parameters:** `run_id = {{job.run_id}}` (all 10 tables of a run share one 5-digit batch); stage also gets
  `run_date = {{job.start_time.iso_date}}` (archive folder date).
- **Compute:** serverless **performance optimized** (`performance_target: PERFORMANCE_OPTIMIZED`) for faster runs.
  A SQL warehouse size does not change job speed (notebook tasks use serverless job compute), and Free Edition only
  offers a 2X-Small warehouse.
- **No automatic retries:** a refused delivery or a failed `ERROR` data-quality rule would fail again or be hidden;
  look at `metadata.dq_results`, fix, then *Repair run*.
- **Schedules:** created **paused** – turn them on under *Schedules & Triggers*.
- **Code:** the tasks run the notebooks straight from GitHub (`git_source`, branch `dev`), so the job files hold no
  user name, workspace path or email and work unchanged in any workspace. Failure emails: add them in the job's
  *Job notifications* panel.

### Step 9 – Bronze layer
`bronze_load` runs the 10 notebooks in `notebooks/bronze/bronze_<system>/`. Each reads its BRONZE row in
`object_config` (stage table, bronze table, business key) and MERGEs the stage batches after its watermark
(stage `LH_BATCH_ID` > last batch merged), oldest first, into `bronze_<system>.<table>`: one row per business key,
`LH_ROW_ID`, `LH_KEY_HASH` (md5 of the key), `LH_ROW_HASH` (md5 of the business columns), `LH_OPERATION_CHANGE` =
INSERT / UPDATE / DELETE, soft deletes, then 9 data-quality checks. Details: [docs/bronze-layer.md](docs/bronze-layer.md).

### Step 10 – Silver layer
`silver_load` runs `notebooks/silver/silver_<system>/<table>.py`. Each notebook holds its business logic (`SPEC`:
types, cleaning, business columns, reject rules, parents) and calls `get_increment_silver`: read the bronze
**Change Data Feed** (commits with `_commit_version` > watermark, `insert` / `update_postimage` rows, one row per key
and commit - no duplicates), retry the quarantine, then load commit by commit with SCD2 for customers, products and
stores and SCD1 for the rest. Bad rows wait in `metadata.silver_quarantine` and load by themselves once valid.
Details: [docs/silver-layer.md](docs/silver-layer.md).

### Step 11 – Gold layer
`gold_load` builds `gold.dim_*` and `gold.fact_*` from silver (`BUILD_SQL` in each notebook, incremental MERGE,
point-in-time keys for SCD2 dimensions, unknown member -1 healed automatically); the `gold.vw_*` KPI views answer
daily sales, monthly KPIs, product performance, customer RFM / lifetime value, returns, promotions, inventory and
payments. Details: [docs/gold-layer.md](docs/gold-layer.md).

### Use this repository in another Databricks account
Nothing in the code is tied to one workspace: tables are named `retail_insights.<schema>.<table>`, notebooks find the
repository from their own folder, and the jobs run from GitHub. In a new workspace:

1. **Git:** Settings → Linked accounts → link GitHub (the repository is private), then Workspace → Create → Git
   folder with the repository URL (to open and run notebooks by hand).
2. **Tables:** run the DDL files in the order of the table in Step 1 in the SQL Editor (catalog `retail_insights`;
   on a workspace without default storage, add a `MANAGED LOCATION` to the `CREATE CATALOG` line first).
3. **S3:** create your bucket ([`docs/setup-s3.md`](docs/setup-s3.md)), put its name and region in
   `config/environments/dev.yaml` (`aws.bucket`, `aws.region` - the only workspace-specific settings), then store
   its IAM key with `notebooks/landing/setup_aws_secret` (secret scope `aws`; the key never goes into Git).
4. **Jobs:** create the 5 jobs from `jobs/*.yml` (Edit as YAML → paste → Save); add your failure email in each job.
5. Run `landing_load`, then `stage_load`, `bronze_load`, `silver_load`, `gold_load`. Silver and gold start from
   empty tables, so their first run loads everything (silver reads the whole bronze feed from version 0).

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
| 5 | Stage → Bronze: MERGE with CDC per stage batch, soft deletes, LH flags and hashes, `bronze_load` job | Done |
| 6 | Silver: cleansing, SCD Type 1 / Type 2, self-healing (quarantine retry, batch resume) | Done |
| 7 | Gold: facts, dimensions, KPI views | Done |
| 7 | Orchestration: Databricks Workflows, retries, notifications | `landing_load`, `stage_load`, `bronze_load` done |
| 8 | Power BI semantic model and dashboards | Planned |
| 9 | Design document and portfolio write-up | Planned |
