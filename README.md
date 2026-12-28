<div align="center">

# 🛒 Retail Insights Data Platform

**An end-to-end, enterprise-style retail data platform – from raw source files in AWS S3 to a Power BI
dashboard – built on Databricks with a metadata-driven medallion architecture.**

*Designed and built by **Praveen Aluru**, Data Engineer*

> **View only.** © 2026 Praveen Aluru – all rights reserved. You are welcome to read this project. Cloning, forking,
> downloading, copying or reusing any part of it (code, SQL, documents, diagrams, report) is not permitted without my
> written permission – see [LICENSE](LICENSE).

![AWS S3](https://img.shields.io/badge/AWS-S3-FF9900?style=for-the-badge&logo=amazons3&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-Serverless-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache-Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta-Lake-00ADD4?style=for-the-badge)
<br/>
![Python](https://img.shields.io/badge/Python-PySpark-3776AB?style=for-the-badge&logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/Databricks-SQL-4479A1?style=for-the-badge&logo=databricks&logoColor=white)
![Power BI](https://img.shields.io/badge/Power-BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![GitHub](https://img.shields.io/badge/GitHub-Git%20flow-181717?style=for-the-badge&logo=github&logoColor=white)

![Layers](https://img.shields.io/badge/layers-landing%20→%20stage%20→%20bronze%20→%20silver%20→%20gold-6f42c1?style=flat-square)
![Tables](https://img.shields.io/badge/tables-30%20layer%20+%2010%20gold-2ea44f?style=flat-square)
![Jobs](https://img.shields.io/badge/Lakeflow%20jobs-5-1f6feb?style=flat-square)
![Report](https://img.shields.io/badge/Power%20BI-13%20pages%20·%2047%20measures-F2C811?style=flat-square)
![Alerts](https://img.shields.io/badge/alerts-email%20%2B%20check%20query-E03131?style=flat-square)
![Status](https://img.shields.io/badge/status-end%20to%20end%20✓-brightgreen?style=flat-square)
<br/>
[![CI](https://github.com/praveenaluru2256/retail-insights-data-platform/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/praveenaluru2256/retail-insights-data-platform/actions/workflows/ci.yml)
[![CD](https://github.com/praveenaluru2256/retail-insights-data-platform/actions/workflows/cd.yml/badge.svg?branch=main)](https://github.com/praveenaluru2256/retail-insights-data-platform/actions/workflows/cd.yml)

[🧭 How to explore](docs/how-to-explore.md) · [🚦 CI / CD](docs/ci-cd.md) · [🏗️ Architecture](docs/architecture.md) · [📚 Design docs](docs/README.md) · [🚀 Setup guide](docs/setup-guide.md) · [📊 Power BI](docs/power-bi-reports.md) · [📧 Alerts](docs/alerts.md) · [📝 Decisions](docs/decisions.md)

<br/>

<img src="docs/images/powerbi-executive-summary.png" alt="Executive Summary page of the Power BI report" width="92%"/>

<sub>Executive Summary – sales KPIs next to pipeline health and data quality, refreshed from the gold layer every hour</sub>

</div>

---

## 👋 About this project

I built this platform to show how I approach data engineering end to end – not one notebook, but the whole chain a
real retail team depends on: eight source systems dropping files every day, a lakehouse that loads only what changed,
keeps history, catches bad data before it reaches a report, and tells me by email when something needs a look.

Everything runs on Databricks Free Edition with AWS S3 as the landing zone. Source data comes from a generator I wrote
that behaves like real feeds – duplicates, changed and deleted records, bad dates and formats, misnamed or empty
files and lines whose parent has not arrived yet – so every layer has real problems to handle. The pipeline runs every hour and the Power BI report on top of it covers both the
business and the health of the pipeline itself.

**New here?** [🧭 How to explore this project](docs/how-to-explore.md) walks you through it step by step – where to
click on GitHub, how to open the report and how to run it in Databricks.

---

## 📑 Contents

[About](#-about-this-project) · [Highlights](#-highlights) · [By the numbers](#-by-the-numbers) · [Architecture](#️-architecture) · [Orchestration](#-orchestration--lakeflow-jobs) ·
[Power BI](#-power-bi) · [Technology](#-technology-stack) · [Repository](#️-repository-structure) · [Quick start](#-quick-start) ·
[Phases](#️-project-phases) · [Security](#-security) · [License](#-license)

---

## ✨ Highlights

| | |
|---|---|
| 🧩 **Metadata-driven** | One reusable function per layer processes all 10 source objects from rows in `metadata.object_config` |
| 🔁 **Incremental end to end** | Epoch-ms watermarks in stage, batch ids in bronze and gold, **Delta Change Data Feed** in silver |
| 🕰️ **History done right** | SCD Type 2 for customers, products and stores; gold facts join the dimension version valid at event time |
| ♻️ **Self-healing** | Idempotent MERGEs, watermarks that move only after success, a silver quarantine retried every run, late-arriving dimensions re-resolved |
| ✅ **Quality gates** | Header checks, reconciliation and column / row / table rules in every layer – `ERROR` stops, `WARN` logs |
| 🧾 **Full lineage** | `LH_*` columns on every row: batch, source file, source row, commit version, md5 key and row hashes |
| 🌍 **Portable** | Jobs run from GitHub, DDL runs end to end, no user paths or secrets in code – works in any Databricks account |
| 📊 **Analyst-ready** | Star schema, 8 KPI views, Power BI semantic model with 47 measures and a last-refresh time on every page, an Executive Summary, 8 business pages and 4 Pipeline Ops pages |
| 📧 **Observable** | Email on job failure or overrun, hourly SQL alerts with a ready query per problem, metadata NULLs all accounted for |

---

## 📈 By the numbers

| 8 | 10 | 40 | 5 | 485 | 13 |
|:---:|:---:|:---:|:---:|:---:|:---:|
| source systems | source objects | layer tables | hourly Lakeflow jobs | data-quality rules | Power BI pages |
| Salesforce · Workday · SAP · Oracle Xstore · Adyen · … | customers → inventory | stage · bronze · silver · gold | landing → gold, CST | ERROR stops · WARN logs | 9 business · 4 pipeline ops |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    GEN["🐍 Data generator<br/>8 source systems<br/>CSV · JSON · Parquet"]
    S3[("☁️ AWS S3<br/>raw · archive · error")]
    VOL[("📁 Landing volume")]
    STG["🟣 Stage<br/>every version"]
    BRZ["🟤 Bronze<br/>latest per key · CDC"]
    SLV["⚪ Silver<br/>typed · SCD1 / SCD2"]
    GLD["🟡 Gold<br/>star schema · KPI views"]
    PBI["📊 Power BI<br/>9 business + 4 ops pages"]
    META[("🟢 Metadata<br/>config · state · DQ · logs")]

    GEN --> S3 & VOL
    VOL --> STG --> BRZ --> SLV --> GLD --> PBI
    META -.- STG & BRZ & SLV & GLD

    classDef src fill:#FFE8CC,stroke:#F08C00,color:#1b1b1b
    classDef s3 fill:#FFF3BF,stroke:#F59F00,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef bi fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    class GEN src
    class S3 s3
    class VOL vol
    class STG stage
    class BRZ bronze
    class SLV silver
    class GLD gold
    class PBI bi
    class META meta
```

| Layer | Schema | Holds | Loaded by | Watermark |
|---|---|---|---|---|
| 📁 Landing | `landing.raw_files` (volume) | Source files, same layout as S3 | `landing_load` | next delivery day |
| 🟣 Stage | `stage_<system>` × 8 | Every delivered version, LH columns + business columns as delivered | `stage_load` | delta column, epoch ms |
| 🟤 Bronze | `bronze_<system>` × 8 | One row per business key, INSERT / UPDATE / soft DELETE, md5 hashes | `bronze_load` | stage `LH_LOADED_DTS` (epoch ms) |
| ⚪ Silver | `silver_<system>` × 8 | Typed, cleaned, business columns, SCD1 / SCD2, quarantine | `silver_load` | bronze commit version (CDF) |
| 🟡 Gold | `gold` | 6 dimensions, 4 facts, 8 KPI views | `gold_load` | silver `LH_BATCH_ID` |
| 🟢 Metadata | `metadata` | config, state, batches, logs, errors, DQ rules and results, quarantine | every job | – |

➡️ Deep dive: [architecture](docs/architecture.md) · [Spark](docs/spark-architecture.md) · [stage](docs/stage-layer.md) ·
[bronze](docs/bronze-layer.md) · [silver](docs/silver-layer.md) · [gold](docs/gold-layer.md)

---

## ⏰ Orchestration – Lakeflow Jobs

```mermaid
flowchart LR
    L["📥 landing_load<br/>every hour :00"] --> S["🟣 stage_load<br/>:05 · 10 tasks + S3 sync"] --> B["🟤 bronze_load<br/>:20 · 10 tasks"] --> V["⚪ silver_load<br/>:40 · 10 tasks"] --> G["🟡 gold_load<br/>next :00 · 6 dims + 4 facts"] --> P["📊 Power BI<br/>refresh"]
    classDef l fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef s fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef b fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef v fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef g fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef p fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    class L l
    class S s
    class B b
    class V v
    class G g
    class P p
```

Serverless **performance optimized** compute, parents before children inside each job, notebooks pulled straight
from GitHub (`git_source`, branch `dev`), hourly schedules (CST) – landing :00, stage :05, bronze :20, silver :40, gold :00. ➡️ [lakeflow-jobs.md](docs/lakeflow-jobs.md)

📧 **Alerts:** each job emails on failure and when it runs past its slot; two hourly SQL alerts email new errors and
warnings from the metadata, each row with a ready **CHECK_QUERY** to paste into the SQL Editor. ➡️ [alerts.md](docs/alerts.md)

---

## 📊 Power BI

**Business pages** – Executive Summary · Sales Overview · Product Performance · Store and Region · Customer Insights ·
Promotions · Returns · Payments · Inventory<br/>
**Pipeline Ops pages** – Pipeline Health · Data Quality Scorecard · Watermarks & Freshness · Errors & Quarantine

<table>
<tr>
<td width="50%"><img src="docs/images/powerbi-sales-overview.png" alt="Sales Overview"/><br/><sub><b>Sales Overview</b> – KPIs, monthly trend, channel mix, margin vs target</sub></td>
<td width="50%"><img src="docs/images/powerbi-store-and-region.png" alt="Store and Region"/><br/><sub><b>Store and Region</b> – regions, store ranking, store type and size</sub></td>
</tr>
<tr>
<td width="50%"><img src="docs/images/powerbi-pipeline-health.png" alt="Pipeline Health"/><br/><sub><b>Pipeline Health</b> – runs by layer and status, daily failures, latest loads</sub></td>
<td width="50%"><img src="docs/images/powerbi-data-quality-scorecard.png" alt="Data Quality Scorecard"/><br/><sub><b>Data Quality Scorecard</b> – pass rate by layer and day, failed checks to review</sub></td>
</tr>
</table>

<details>
<summary>🖼️ All 13 pages</summary>

| | |
|---|---|
| ![Executive Summary](docs/images/powerbi-executive-summary.png) | ![Sales Overview](docs/images/powerbi-sales-overview.png) |
| ![Product Performance](docs/images/powerbi-product-performance.png) | ![Store and Region](docs/images/powerbi-store-and-region.png) |
| ![Customer Insights](docs/images/powerbi-customer-insights.png) | ![Promotions](docs/images/powerbi-promotions.png) |
| ![Returns](docs/images/powerbi-returns.png) | ![Payments](docs/images/powerbi-payments.png) |
| ![Inventory](docs/images/powerbi-inventory.png) | ![Pipeline Health](docs/images/powerbi-pipeline-health.png) |
| ![Data Quality Scorecard](docs/images/powerbi-data-quality-scorecard.png) | ![Watermarks & Freshness](docs/images/powerbi-watermarks-freshness.png) |
| ![Errors & Quarantine](docs/images/powerbi-errors-quarantine.png) | |

</details>

- **Semantic model:** Import mode on gold + metadata, 16 star relationships, marked date table, 24 business and 22 ops DAX measures
- **Report:** navy title bar, page navigation buttons, synced Year / Month / Region / Channel slicers, KPI cards, targets on gauges
- **Status colours:** green = succeeded / passed, red = failed, grey = skipped, amber / orange by severity
- ➡️ [semantic-model.md](docs/semantic-model.md) · [power-bi-reports.md](docs/power-bi-reports.md) · [powerbi/](powerbi/README.md)

---

## 🧰 Technology stack

| Area | Technology |
|---|---|
| ☁️ Storage | AWS S3 (versioned, SSE-S3, lifecycle) + Unity Catalog volume |
| ⚡ Processing | Databricks serverless, PySpark, Spark SQL |
| 🗃️ Table format | Delta Lake – MERGE, Change Data Feed, liquid clustering, deletion vectors |
| 🛡️ Governance | Unity Catalog – catalog `retail_insights`, PK / FK constraints, secret scopes |
| ⏰ Orchestration | Databricks Lakeflow Jobs (5 jobs, YAML in Git) |
| 🐙 Version control | GitHub – `feature/*` → `dev` → `main` with pull requests |
| 📊 BI | Power BI Desktop – semantic model + report |
| 🐍 Data | Python generator: 10 entities, daily CDC deliveries, deliberate defects |

---

## 🗂️ Repository structure

```
retail-insights-data-platform/
├── 📁 config/environments/     dev.yaml – catalog, landing root, bucket (no secrets)
├── 🐍 data_generator/          realistic retail source data: baseline + daily CDC deliveries
├── 📚 docs/                    design documentation (start at docs/README.md)
├── ⏰ jobs/                    5 Lakeflow job definitions (YAML)
├── 📓 notebooks/
│   ├── landing/               put_delivery_s3 · setup_aws_secret
│   ├── stage/stage_<system>/  one notebook per table (10)
│   ├── bronze/bronze_<system>/
│   ├── silver/silver_<system>/   SPEC = the table's business logic
│   └── gold/                  dim_* · fact_* (BUILD_SQL)
├── 📊 powerbi/                 retail-insights.pbix + README
├── 🧾 sql/
│   ├── setup/                 catalog, schemas, volume
│   ├── metadata/              metadata tables + object_config seed
│   ├── stage/ · bronze/ · silver/   one DDL file per table (+ its DQ rules)
│   └── gold/ · gold/views/    dimensions, facts, KPI views
├── 🧩 src/retail_insights/
│   ├── framework/             config, batches, logging, errors, retry, S3 bridge
│   └── macros/                get_increment_stage / bronze / silver / gold
└── ✅ tests/                   dq runner, schema checks, reconciliation, layer checks
```

---

## 🚀 Quick start

1. **Tables** – run the DDL in order in the Databricks SQL Editor (setup → metadata → stage → bronze → silver → gold → views).
2. **S3** – create the bucket ([setup-s3.md](docs/setup-s3.md)), set `aws.bucket` / `aws.region` in `config/environments/dev.yaml`.
3. **Secret** – store the bucket's IAM key with `notebooks/landing/setup_aws_secret` (secret scope `aws`).
4. **Git** – link GitHub in Databricks and create a Git folder for the repository.
5. **Jobs** – create the 5 jobs from `jobs/*.yml` (*Edit as YAML* → paste → Save).
6. **Run** – `landing_load` → `stage_load` → `bronze_load` → `silver_load` → `gold_load`.
7. **Report** – open `powerbi/retail-insights.pbix`, point it at your workspace, refresh.

➡️ Full step-by-step instructions: **[docs/setup-guide.md](docs/setup-guide.md)**

---

## 🗺️ Project phases

| Phase | Scope | Status |
|---|---|---|
| 1 | Foundation: architecture, S3 + Unity Catalog design, repository | ✅ Done |
| 2 | Source data generation (baseline + daily CDC deliveries) | ✅ Done |
| 3 | Metadata-driven framework | ✅ Done |
| 4 | Stage: file checks, incremental load, archive / recovery, data quality | ✅ Done |
| 5 | Bronze: one row per key, CDC MERGE, soft deletes, hashes | ✅ Done |
| 6 | Silver: Change Data Feed, types, SCD1 / SCD2, self-healing quarantine | ✅ Done |
| 7 | Gold: star schema, point-in-time keys, KPI views | ✅ Done |
| 8 | Orchestration: 5 Lakeflow jobs from GitHub | ✅ Done |
| 9 | Power BI semantic model, 9 business pages (with an Executive Summary) and 4 Pipeline Ops pages | ✅ Done |
| 10 | Design documentation | ✅ Done |
| 11 | CI / CD: GitHub Actions checks on every pull request, Databricks Asset Bundle deploy on every merge into main (live 28 Dec 2026) | ✅ Done |

---

## 🔐 Security

- No credentials, tokens, account keys or `.databrickscfg` are ever committed (`.gitignore` blocks the usual files).
- The AWS key lives only in the Databricks secret scope `aws`; Databricks tokens only in Power BI Desktop and in the
  GitHub secret `DATABRICKS_TOKEN` used by CD (masked in logs, rotated every 90 days).
- `.env.example` holds placeholders; copy it to `.env` (git-ignored) for local use.

---

## 📜 License

© 2026 **Praveen Aluru**. All rights reserved. This repository is shared **for viewing only** as part of my
portfolio. Copying, cloning, forking, reusing or presenting any part of it – code, SQL, documentation, diagrams,
screenshots or the Power BI report – requires my written permission. See [LICENSE](LICENSE).

---

<div align="center">

© 2026 Praveen Aluru · Designed and built by **Praveen Aluru**, Data Engineer · [GitHub](https://github.com/praveenaluru2256) · [Design docs](docs/README.md) · [Decisions log](docs/decisions.md)

<sub>Databricks · Delta Lake · PySpark · AWS S3 · Power BI</sub>

</div>
