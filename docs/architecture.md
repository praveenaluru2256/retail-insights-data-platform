# 🏗️ Architecture – Retail Insights Data Platform

> End-to-end design: where the data comes from, how it moves through the **medallion layers** on Databricks, how
> it is governed, and how Power BI reads it. Layer details: [stage](stage-layer.md) · [bronze](bronze-layer.md) ·
> [silver](silver-layer.md) · [gold](gold-layer.md) · [Spark](spark-architecture.md) · [jobs](lakeflow-jobs.md) ·
> [semantic model](semantic-model.md) · [reports](power-bi-reports.md).

---

## 1. The big picture

```mermaid
flowchart LR
    subgraph SRC["🏢 Source systems (simulated)"]
        direction TB
        SF["Salesforce<br/>customers"]
        SFMC["Salesforce MC<br/>promotions"]
        S4["SAP S/4HANA<br/>products"]
        AR["SAP Ariba<br/>suppliers"]
        WD["Workday<br/>stores"]
        XS["Oracle Xstore<br/>orders · items · returns"]
        AD["Adyen<br/>payments"]
        WMS["Manhattan WMS<br/>inventory"]
    end

    GEN["🐍 data_generator<br/>daily CSV · JSON · Parquet"]
    S3[("☁️ AWS S3<br/>raw · archive · error<br/>system of record")]
    VOL[("📁 UC Volume<br/>landing.raw_files")]

    subgraph DBX["🧱 Databricks · Unity Catalog <b>retail_insights</b>"]
        direction LR
        STG["🟣 Stage<br/>stage_&lt;system&gt;<br/>every delivered version"]
        BRZ["🟤 Bronze<br/>bronze_&lt;system&gt;<br/>one row per key · CDC"]
        SLV["⚪ Silver<br/>silver_&lt;system&gt;<br/>typed · SCD1 / SCD2"]
        GLD["🟡 Gold<br/>gold<br/>star schema + KPI views"]
        META[("🟢 metadata<br/>config · state · logs · DQ")]
    end

    PBI["📊 Power BI<br/>semantic model · 8 pages"]
    GH["🐙 GitHub<br/>code · DDL · jobs"]

    SRC -.-> GEN
    GEN -- "put_delivery_s3" --> S3
    GEN -- "same files" --> VOL
    VOL --> STG --> BRZ --> SLV --> GLD --> PBI
    META -. drives .- STG & BRZ & SLV & GLD
    VOL -. "archive / error moves<br/>mirrored back" .-> S3
    GH -. "git_source (branch dev)" .-> DBX

    classDef src fill:#FFE8CC,stroke:#F08C00,color:#1b1b1b
    classDef s3 fill:#FFF3BF,stroke:#F59F00,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef bi fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    classDef gh fill:#F1F3F5,stroke:#212529,color:#1b1b1b
    class SF,SFMC,S4,AR,WD,XS,AD,WMS,GEN src
    class S3 s3
    class VOL vol
    class STG stage
    class BRZ bronze
    class SLV silver
    class GLD gold
    class META meta
    class PBI bi
    class GH gh
```

| # | Step | Where | What happens |
|---|---|---|---|
| 1 | Generate | `data_generator` | One day of source files per run, with deliberate data defects to exercise data quality |
| 2 | Deliver | `landing_load` → `put_delivery_s3` | Files go to **S3 `raw/`** (system of record) and the **landing volume `raw/`**; last run's moves are mirrored to S3 first |
| 3 | Stage | `stage_load` | Header checks → rows with delta column > watermark appended → file archived → reconcile → DQ rules |
| 4 | Bronze | `bronze_load` | Stage batches after the watermark MERGEd per key: INSERT / UPDATE / soft DELETE, md5 hashes |
| 5 | Silver | `silver_load` | Bronze **Change Data Feed** → types, cleaning, business rules → SCD1 / SCD2; bad rows to quarantine |
| 6 | Gold | `gold_load` | Dimensions then facts, incremental MERGE, point-in-time keys; 8 KPI views |
| 7 | Report | Power BI Desktop | Import-mode semantic model on gold, 24 DAX measures, 8 report pages |

---

## 2. Design principles

| Principle | How it shows up |
|---|---|
| 🧩 **Metadata-driven** | One reusable function per layer (`get_increment_stage / bronze / silver / gold`), driven by `metadata.object_config` rows – a new table is a config row + DDL + a copied notebook |
| 🔁 **Incremental everywhere** | Stage: epoch-ms watermark on the delta column · Bronze: epoch-ms watermark on stage `LH_LOADED_DTS` · Silver: bronze Delta commit version (CDF) · Gold: silver `LH_BATCH_ID` |
| ♻️ **Idempotent & self-healing** | MERGE + hash change detection, watermarks move only after success, silver quarantine retried every run, gold unknown members (-1) re-resolved every run |
| 🧾 **Lineage on every row** | `LH_*` columns: batch, source file, source row, commit version, hashes, effective dates |
| ✅ **Quality gates in every layer** | Rules in `metadata.dq_rules`, results in `dq_results`; `ERROR` fails the task, `WARN` is logged |
| 📜 **DDL by hand, never from code** | One SQL file per table, run once in the SQL Editor; scripts are complete and safe to re-run |
| 🌍 **Portable** | Jobs run notebooks from GitHub (`git_source`), notebooks find the repo from their own folder, no user paths or emails in code |
| 🔐 **No secrets in Git** | AWS key in Databricks secret scope `aws`; Databricks token stays in Power BI Desktop |

---

## 3. Daily data flow

```mermaid
sequenceDiagram
    autonumber
    participant J as ⏰ Lakeflow Jobs
    participant L as landing_load
    participant S3 as ☁️ S3 bucket
    participant V as 📁 Landing volume
    participant ST as 🟣 Stage
    participant B as 🟤 Bronze
    participant SV as ⚪ Silver
    participant G as 🟡 Gold
    participant M as 🟢 metadata

    J->>L: every hour :00 (10:00, 11:00 ... CST)
    L->>S3: mirror previous archive/ and error/ moves
    L->>S3: upload day N files to raw/
    L->>V: copy the same files to raw/
    L->>M: delivery_log
    J->>ST: :05 stage_load (10 tasks + S3 sync)
    ST->>V: read raw/, header checks
    ST->>M: watermark (epoch ms), batch_log, dq_results
    ST->>V: move file to archive/YYYY/MM/DD
    ST->>S3: sync_s3_archive: same moves in S3 (raw/ emptied)
    J->>B: :20 bronze_load
    B->>ST: stage batches > watermark
    B->>M: watermark = last stage batch
    J->>SV: :40 silver_load
    SV->>B: Change Data Feed after last commit
    SV->>M: quarantine retry, watermark = commit version
    J->>G: next :00 gold_load
    G->>SV: silver batches > watermark
    G->>M: watermark = last silver batch
```

---

## 4. AWS S3 design

**Bucket:** `praveen-retail-insights-raw-400399` (region `us-east-2`) — setup steps: [`setup-s3.md`](setup-s3.md)

| Setting | Value | Why |
|---|---|---|
| Block all public access | On | Raw data is never public |
| Versioning | On | Recover from accidental overwrite / delete |
| Default encryption | SSE-S3 | Encryption at rest at no cost |
| Lifecycle | delete noncurrent versions after 30 days, remove expired delete markers, abort incomplete multipart uploads after 7 days | Keep storage cost near $0 |

**Folder layout** – one folder per system of record, dated file names (ADR-020, ADR-026):

```
s3://<bucket>/
├── raw/                                           # delivered, waiting to be loaded
│   ├── salesforce/customers_20260113.csv
│   ├── salesforce_mc/promotions_20260113.json
│   ├── sap_s4hana/products_20260113.json
│   ├── sap_ariba/suppliers_20260113.csv
│   ├── workday/stores_20260113.csv
│   ├── oracle_xstore/orders_20260113.parquet · order_items_20260113.parquet · returns_20260113.json
│   ├── adyen/payments_20260113.csv
│   └── manhattan_wms/inventory_20260113.csv
├── archive/<system>/<YYYY>/<MM>/<DD>/<object>_<YYYYMMDD>.<ext>   # loaded (processing date)
└── error/<system>/<YYYY>/<MM>/<DD>/<file>                        # rejected by the file checks
```

- The system folder `raw/<system>` = the stage schema `stage_<system>`, so a file's owner is obvious end to end.
- File columns = the stage table's business columns (same names and order); Stage only adds the LH columns.
- Mixed formats (CSV, JSON, Parquet) deliberately exercise the framework's format handling.

### S3 ⇄ volume sync (Free Edition)

Free Edition cannot create storage credentials or external locations, so the volume is a **managed** copy kept in
step from Databricks with boto3 (key in secret scope `aws`). Details: [s3-volume-sync.md](s3-volume-sync.md).

```mermaid
flowchart LR
    D["landing_load<br/>put_delivery_s3"] -->|"1 · mirror_moves()"| A["S3 archive/ · error/"]
    D -->|"2 · upload"| R["S3 raw/"]
    D -->|"2 · copy"| VR["Volume raw/"]
    VR -->|"stage_load reads"| ST["Stage tables"]
    ST -->|"archive_file()"| VA["Volume archive/"]
    VA -->|"sync_s3_archive<br/>(last stage_load task)"| A
    R -.-> A

    classDef s3 fill:#FFF3BF,stroke:#F59F00,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef job fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    class A,R s3
    class VR,VA vol
    class D job
    class ST stage
```

> The stage notebooks never touch S3. The last task of `stage_load`, `sync_s3_archive`, moves the loaded files from
> S3 `raw/` to the same `archive/` path right after the load, so S3 `raw/` is empty once the day is loaded.
> `landing_load` runs the same sync first, as a safety net.

### File routing: raw → archive or error

```mermaid
flowchart LR
    F["raw/&lt;system&gt;/&lt;file&gt;"] --> C{"Header checks<br/>name · format · not empty · columns"}
    C -- pass --> L["Load new rows<br/>into stage"]
    C -- fail --> E["error/&lt;system&gt;/YYYY/MM/DD/<br/>+ execution_error row"]
    L -- success --> AR["archive/&lt;system&gt;/YYYY/MM/DD/<br/>= LH_SOURCE_FILE_PATH"]
    L -- runtime failure --> F

    classDef ok fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    classDef step fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    class AR ok
    class E bad
    class F,C,L step
```

- `error/` is only for **file-level** problems; bad **rows** are handled by data quality and the silver quarantine.
- A file whose load fails at runtime stays in `raw/`, so the next run retries it.
- To reprocess a fixed file, put it back under `raw/<system>/` and rerun.

---

## 5. Unity Catalog design

```mermaid
flowchart TB
    CAT["📚 retail_insights (catalog)"]
    CAT --> LAND["landing<br/>volume raw_files"]
    CAT --> STG["stage_salesforce · stage_salesforce_mc · stage_sap_s4hana · stage_sap_ariba<br/>stage_workday · stage_oracle_xstore · stage_adyen · stage_manhattan_wms"]
    CAT --> BRZ["bronze_&lt;same 8 systems&gt;"]
    CAT --> SLV["silver_&lt;same 8 systems&gt;"]
    CAT --> GLD["gold<br/>6 dim_* · 4 fact_* · 8 vw_*"]
    CAT --> MET["metadata<br/>object_config · object_state · batch_log · execution_log · execution_error<br/>error_notification · delivery_log · dq_rules · dq_results · dq_logs · silver_quarantine"]

    classDef cat fill:#212529,stroke:#212529,color:#ffffff
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    class CAT cat
    class LAND vol
    class STG stage
    class BRZ bronze
    class SLV silver
    class GLD gold
    class MET meta
```

### Naming conventions

| Object | Pattern | Example |
|---|---|---|
| Stage table | `stage_<system>.<object>` | `stage_salesforce.customers` |
| Bronze table | `bronze_<system>.<object>` | `bronze_salesforce.customers` |
| Silver table | `silver_<system>.<object>` | `silver_salesforce.customers` |
| Dimension | `gold.dim_<entity>` | `gold.dim_customer` |
| Fact | `gold.fact_<process>` | `gold.fact_sales` |
| KPI view | `gold.vw_<purpose>` | `gold.vw_monthly_kpis` |
| Lineage column | `LH_<NAME>` (upper case) | `LH_BATCH_ID`, `LH_KEY_HASH` |
| Notebook | `notebooks/<layer>/<layer>_<system>/<object>.py` | `notebooks/silver/silver_salesforce/customers.py` |
| DDL file | `sql/<layer>/<layer>_<system>/<object>.sql` | `sql/bronze/bronze_adyen/payments.sql` |

### Tables, volumes and locations

| Object | What it is | In this project |
|---|---|---|
| **Managed table** | Unity Catalog stores and manages the files | Every stage, bronze, silver, gold and metadata table (Delta) |
| **Managed volume** | Governed folder for non-tabular files | `landing.raw_files` – the landing copy of S3 |
| **Storage credential / external location** | IAM role + S3 path that UC can use | Not available on Free Edition; on a paid workspace `landing_root` becomes an external volume on the bucket and nothing else changes |

---

## 6. Security

| Secret | Where it lives | Never |
|---|---|---|
| AWS access key (bucket-only IAM user) | Databricks secret scope `aws`, read with `dbutils.secrets.get` at run time | printed, logged, written to a file or Git |
| Databricks personal access token (Power BI) | Power BI Desktop credential store on the user's machine | saved in the `.pbix` or the repo |
| GitHub access | Databricks linked account (OAuth) | in code or job files |

See also: [decisions.md](decisions.md) (ADR log) · [metadata-framework.md](metadata-framework.md) · [data-quality.md](data-quality.md).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
