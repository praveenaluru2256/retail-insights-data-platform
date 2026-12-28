# 📚 Design documentation

> The complete design of the Retail Insights Data Platform, from source files to Power BI. Start with the
> architecture, then follow the data through each layer.

```mermaid
flowchart LR
    A["🏗️ Architecture"] --> SP["⚡ Spark"]
    A --> ST["🟣 Stage"] --> BR["🟤 Bronze"] --> SV["⚪ Silver"] --> GD["🟡 Gold"] --> SM["🧮 Semantic model"] --> RP["📊 Reports"]
    A --> MF["🟢 Metadata"]
    A --> JB["⏰ Lakeflow Jobs"]
    A --> GH["🐙 GitHub"]


    classDef arch fill:#212529,stroke:#212529,color:#ffffff
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef bi fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef ops fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    class A arch
    class ST stage
    class BR bronze
    class SV silver
    class GD gold
    class SM,RP bi
    class MF meta
    class SP,JB,GH ops
```

## 🧭 Reading order

First time here? Start with [🧭 How to explore this project](how-to-explore.md) – a click-by-click tour.

**Word versions** of the design (one document per topic, plus an overview) are in [`docs/design/`](design/): [00 - Solution Design Overview](design/00%20-%20Solution%20Design%20Overview.docx) · [01 - Architecture](design/01%20-%20Architecture.docx) · [02 - Source Data Model](design/02%20-%20Source%20Data%20Model.docx) · [03 - AWS S3 Setup](design/03%20-%20AWS%20S3%20Setup.docx) · [04 - S3 and Volume Sync](design/04%20-%20S3%20and%20Volume%20Sync.docx) · [05 - Spark Architecture](design/05%20-%20Spark%20Architecture.docx) · [06 - Metadata Framework](design/06%20-%20Metadata%20Framework.docx) · [07 - Stage Layer](design/07%20-%20Stage%20Layer.docx) · [08 - Bronze Layer](design/08%20-%20Bronze%20Layer.docx) · [09 - Silver Layer](design/09%20-%20Silver%20Layer.docx) · [10 - Gold Layer](design/10%20-%20Gold%20Layer.docx) · [11 - Data Quality](design/11%20-%20Data%20Quality.docx) · [12 - Lakeflow Jobs](design/12%20-%20Lakeflow%20Jobs.docx) · [13 - Alerts and Monitoring](design/13%20-%20Alerts%20and%20Monitoring.docx) · [14 - Semantic Model](design/14%20-%20Semantic%20Model.docx) · [15 - Power BI Reports](design/15%20-%20Power%20BI%20Reports.docx) · [16 - Setup and Run Guide](design/16%20-%20Setup%20and%20Run%20Guide.docx) · [17 - Branching Strategy](design/17%20-%20Branching%20Strategy.docx) · [18 - Architecture Decisions](design/18%20-%20Architecture%20Decisions.docx) · [19 - How to Explore](design/19%20-%20How%20to%20Explore.docx).

| # | Document | What you learn |
|---|---|---|
| 0 | [🚦 CI / CD](ci-cd.md) | Checks on every pull request, deployment of the jobs on every merge into main |
| 1 | [🏗️ Architecture](architecture.md) | End-to-end flow, S3 design, Unity Catalog, naming, security |
| 2 | [⚡ Spark architecture](spark-architecture.md) | Serverless compute, notebook → Spark work, Delta features, performance rules |
| 3 | [🟢 Metadata framework](metadata-framework.md) | `object_config`, `object_state`, logs, watermarks per layer |
| 4 | [🟣 Stage layer](stage-layer.md) | File checks, epoch-ms watermark, LH columns, batches, archive |
| 5 | [🟤 Bronze layer](bronze-layer.md) | One row per key, CDC MERGE, soft deletes, md5 hashes |
| 6 | [⚪ Silver layer](silver-layer.md) | Change Data Feed, types and business rules, SCD1 / SCD2, quarantine |
| 7 | [🟡 Gold layer](gold-layer.md) | Star schema, point-in-time keys, unknown members, KPI views |
| 8 | [✅ Data quality](data-quality.md) | Rules, checks per layer, ERROR vs WARN, reconciliation |
| 9 | [⏰ Lakeflow Jobs](lakeflow-jobs.md) | 5 jobs, task graphs, schedule, settings, recovery |
| 9a | [📧 Email alerts](alerts.md) | Job failure / duration emails, hourly SQL alerts with a CHECK_QUERY per problem |
| 10 | [🧮 Semantic model](semantic-model.md) | Power Query rules, star relationships, 24 measures |
| 11 | [📊 Power BI reports](power-bi-reports.md) | Executive Summary, 8 business + 4 Pipeline Ops pages, layout, colours, screenshots |
| 12 | [🐙 GitHub & branching](branching-strategy.md) | Branches, PR flow, Git folder, what never goes in Git |

## 🛠️ Operations and reference

| Document | Use it when |
|---|---|
| [🚀 Setup and run guide](setup-guide.md) | Building from an empty workspace, or moving to another account |
| [☁️ S3 setup](setup-s3.md) | Creating the bucket |
| [🔄 S3 ⇄ volume sync](s3-volume-sync.md) | Understanding why files sit in S3 `raw/` after stage |
| [🗂️ Source data model](source-data-model.md) | Source entities, keys and defects the generator injects |
| [📝 Decisions (ADR log)](decisions.md) | Why something is built the way it is (ADR-001 … ADR-039) |

## 🎨 Colour legend used in every diagram

| Colour | Meaning |
|---|---|
| 🟠 orange | source systems / generator |
| 🟡 light yellow | AWS S3 |
| 🔵 blue | landing volume, compute, operations |
| 🟣 purple | stage |
| 🟤 bronze | bronze |
| ⚪ grey | silver |
| 🟡 gold | gold |
| 🟢 green | metadata, data quality, success |
| 🩷 pink | Power BI |
| 🔴 red | errors, rejected rows |

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
