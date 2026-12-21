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
│   ├── setup/               # catalog, schema, volume creation
│   ├── metadata/            # metadata table DDL + seed data
│   ├── bronze/ silver/ gold/
│   └── validation/          # data validation queries
├── src/
│   └── retail_insights/
│       ├── framework/       # reusable functions: config, watermark, CDC, logging
│       ├── bronze/ silver/ gold/
├── tests/                   # unit tests for framework functions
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
   `silver` schemas and the `raw_files` volume.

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

### Step 4 – Generate source data and land it
Follow [`data_generator/README.md`](data_generator/README.md): generate files, upload `raw/` to S3,
upload the zip to the volume, run `notebooks/landing/01_extract_landing_zip.py`, then
[`sql/validation/phase2_landing_checks.sql`](sql/validation/phase2_landing_checks.sql).

### Step 5 – Create the metadata framework
In the Databricks Git folder run `notebooks/metadata/00_setup_metadata_framework.py`, then
`notebooks/metadata/01_framework_smoke_test.py`. Optional SQL checks:
[`sql/validation/phase3_metadata_checks.sql`](sql/validation/phase3_metadata_checks.sql).

### Step 6 – Create the Stage layer (Phase 4.1)
Run `notebooks/stage/00_setup_stage_layer.py`, then
[`sql/validation/phase4_1_stage_design_checks.sql`](sql/validation/phase4_1_stage_design_checks.sql).
See [`docs/stage-layer.md`](docs/stage-layer.md).

### Step 7 – Check landing files (Phase 4.2)
Run `notebooks/stage/01_validate_landing_files.py` with `dry_run = true` to preview, then with
`dry_run = false` to move bad files to `error/` and log them. Apply the printed `aws s3 mv`
commands in AWS CloudShell so S3 matches. Checks:
[`sql/validation/phase4_2_file_validation_checks.sql`](sql/validation/phase4_2_file_validation_checks.sql).

### Step 8 – Load Stage (Phase 4.3)
Run `notebooks/stage/02_load_stage.py`, then
[`sql/validation/phase4_3_stage_load_checks.sql`](sql/validation/phase4_3_stage_load_checks.sql).

### Local development
```bash
pip install -r requirements-dev.txt
pytest -q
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
| 4.4 | Archive, reruns and recovery | Planned |
| 4.5 | Stage validation and PR | Planned |
| 4.6+ | Stage → Bronze: full, incremental, CDC | Planned |
| 5 | Silver: cleansing, data quality, business rules | Planned |
| 6 | Gold: dimensional model, SCD1/SCD2, aggregates | Planned |
| 7 | Orchestration: Databricks Workflows, retries, notifications | Planned |
| 8 | Power BI semantic model and dashboards | Planned |
| 9 | Design document and portfolio write-up | Planned |
