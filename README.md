# Retail Insights Data Platform

An end-to-end, enterprise-style retail data engineering and analytics platform built on
**AWS S3**, **Databricks (Unity Catalog, Delta Lake, PySpark, Databricks SQL, Workflows)**,
**GitHub**, and **Power BI**.

It follows the **Medallion Architecture** (Landing → Bronze → Silver → Gold) and is driven by a
**metadata-driven framework**: one set of reusable PySpark functions processes every table based on
rows in metadata tables, instead of one hardcoded pipeline per table.

> Status: **Phase 4 – Landing → Stage** (4.1 stage design)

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
 │  metadata: object_config · object_state · execution_log · error_log ·     │
 │           notification_log                                                │
 │                                                                           │
 │  Orchestration: Databricks Workflows (Jobs)                               │
 └───────────────────────────────────────────────┬───────────────────────────┘
                                                 ▼
                                      Power BI semantic model + dashboards
```

| Layer | Schema | Purpose |
|---|---|---|
| Landing | `retail_insights.landing` | Raw source files (Volume `raw_files`), mirrored from S3 |
| Stage | `retail_insights.stage_<system>` (e.g. `stage_salesforce`) | One schema per system of record; one table per object with one delivery mode; LH columns + business columns as delivered |
| Bronze | `retail_insights.bronze` | Raw data as Delta tables + ingestion metadata, CDC captured |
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
├── notebooks/               # thin Databricks entry-point notebooks
├── powerbi/                 # semantic model notes, DAX measures, report screenshots
├── sql/
│   ├── setup/               # catalog, schemas (incl. 8 stage_<system> schemas), volume
│   ├── metadata/            # metadata table DDL (6 tables) + seed data
│   └── stage/               # stage table DDL (10 tables)
├── src/
│   └── retail_insights/
│       └── framework/       # code the notebooks import: config, S3 copy, stage load, batch log, logging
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

DDL run order for a fresh environment (all files are safe to re-run):

| # | File | Creates |
|---|---|---|
| 1 | `sql/setup/01_create_catalog_schemas.sql` | catalog, layer schemas, 8 stage schemas, landing volume |
| 2 | `sql/metadata/01_create_metadata_tables.sql` | object_config, object_state, execution_log, error_log, notification_log, batch_log |
| 3 | `sql/metadata/02_seed_object_config.sql` | the 10 source objects + their state rows |
| 4 | `sql/stage/01_create_stage_tables.sql` | the 10 stage tables (or let `notebooks/stage/get_increment_stage.py` create them) |

When the stage column layout changes, update `sql/stage/01_create_stage_tables.sql` by hand;
`get_increment_stage` builds the live tables from `object_config` and the landing files either way.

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
Each day's source files are generated straight into the bucket's `raw/<system>/` folders by
`notebooks/landing/put_delivery_s3` (Step 7); `get_increment_stage` copies them into the volume.
See [`data_generator/README.md`](data_generator/README.md) and [`docs/s3-volume-sync.md`](docs/s3-volume-sync.md).

### Step 5 – Create the metadata framework
In the Databricks Git folder run `notebooks/metadata/00_setup_metadata_framework.py`.

### Step 6 – Stage layer: `get_increment_stage` (Phase 4)
One notebook, `notebooks/stage/get_increment_stage.py` (job task `get_increment_stage`), does the whole stage step:
prepares the stage schemas and tables, checks the landing files (bad files → `error/<system>/YYYY/MM/DD/`),
loads new files incrementally under a new 5-digit batch and archives them (in the volume and in S3).
Its last cell shows the batches so far. See [`docs/stage-layer.md`](docs/stage-layer.md).

### Step 7 – Daily delivery, archive and recovery (Phase 4.4)
All in Databricks:

0. One-time: an IAM user limited to the bucket + access key (AWS console, IAM is free), stored with
   `notebooks/landing/setup_aws_secret` (hidden prompts → secret scope `aws`). See [`docs/s3-volume-sync.md`](docs/s3-volume-sync.md).
1. `notebooks/landing/put_delivery_s3` → generates the next day straight into `s3://<bucket>/raw/<system>/<object>.<ext>`.
2. `notebooks/stage/get_increment_stage` → copies the new S3 files into the volume, loads them under a new batch,
   moves them to `archive/<system>/YYYY/MM/DD/` (rejected ones to `error/`) in the volume **and** in S3.
3. Check the result in the notebook's last cell ("Batches so far") or `metadata.batch_log`.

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
| 4.5 | Stage validation and PR | Planned |
| 4.6+ | Stage → Bronze: full, incremental, CDC | Planned |
| 5 | Silver: cleansing, data quality, business rules | Planned |
| 6 | Gold: dimensional model, SCD1/SCD2, aggregates | Planned |
| 7 | Orchestration: Databricks Workflows, retries, notifications | Planned |
| 8 | Power BI semantic model and dashboards | Planned |
| 9 | Design document and portfolio write-up | Planned |
