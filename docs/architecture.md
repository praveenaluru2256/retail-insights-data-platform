# Architecture – Retail Insights Data Platform

## 1. Overview

Source files are generated, stored in **AWS S3** as the system of record, mirrored into a
**Unity Catalog Volume**, and processed through **Bronze → Silver → Gold** Delta tables on
Databricks. A metadata-driven framework in the `control` schema drives every load.
Power BI reads from Gold.

```
Generator ─▶ S3 raw/ ─▶ UC Volume landing ─▶ Bronze ─▶ Silver ─▶ Gold ─▶ Power BI
                                   ▲             ▲         ▲        ▲
                                   └──── control.object_config / object_state / logs ────┘
```

## 2. AWS S3 design

**Bucket:** `praveen-retail-insights-raw-400399` (region `us-east-2`) — setup steps: [`setup-s3.md`](setup-s3.md)

| Setting | Value | Why |
|---|---|---|
| Block all public access | On | Raw data is never public |
| Versioning | On | Recover from accidental overwrite / delete |
| Default encryption | SSE-S3 | Encryption at rest at no cost |
| Lifecycle | `expire-noncurrent-versions-30d`: delete noncurrent versions after 30 days, remove expired delete markers, abort incomplete multipart uploads after 7 days | Keep storage cost near $0 |

**Folder layout**

```
s3://<bucket>/
├── raw/
│   └── retail_pos/                       # source system
│       ├── customers/
│       │   ├── load_type=full/load_date=2025-12-31/customers_20251231.csv
│       │   └── load_type=incremental/load_date=2026-01-01/customers_20260101.csv
│       ├── products/        (json)
│       ├── stores/
│       ├── orders/          (parquet)
│       ├── order_items/
│       ├── payments/
│       ├── inventory/
│       ├── returns/
│       ├── suppliers/
│       └── promotions/
└── archive/                              # processed files moved here (optional)
```

Design choices:
- `load_type=` and `load_date=` partitions make full vs incremental loads and replays explicit.
- One folder per entity so each control-table row maps to one path.
- Mixed formats (CSV, JSON, Parquet) deliberately exercise the framework's format handling.

The Unity Catalog Volume `retail_insights.landing.raw_files` mirrors the `raw/` layout exactly,
so the same relative paths work in both places.

## 3. Unity Catalog design

```
retail_insights                (catalog)
├── landing   → raw_files      (managed volume: landing files)
├── bronze                     (raw Delta + _ingest metadata, CDC op column)
├── silver                     (cleansed, conformed, DQ-validated)
├── gold                       (dim_*, fact_*, agg_*, vw_*)
└── control                    (object_config, object_state, execution_log,
                                error_log, notification_log)
```

**Naming conventions**

| Object | Pattern | Example |
|---|---|---|
| Bronze table | `bronze.<entity>` | `bronze.customers` |
| Silver table | `silver.<entity>` | `silver.customers` |
| Dimension | `gold.dim_<entity>` | `gold.dim_customer` |
| Fact | `gold.fact_<process>` | `gold.fact_sales` |
| Aggregate | `gold.agg_<grain>` | `gold.agg_daily_store_sales` |
| View | `gold.vw_<purpose>` | `gold.vw_sales_dashboard` |

## 4. S3, storage credentials, external locations, and tables

How these fit together on a full (paid) Databricks workspace:

| Object | What it is |
|---|---|
| **Storage credential** | A Unity Catalog object wrapping an AWS IAM role that Databricks can assume to reach S3. |
| **External location** | Pairs an S3 path (`s3://bucket/raw`) with a storage credential, and is where READ FILES / WRITE FILES permissions are granted. |
| **External table** | A table whose data files live at a path you control, inside an external location. Dropping it leaves the files. |
| **Managed table** | A table whose files Unity Catalog stores and manages. Dropping it deletes the data. This is the recommended default for Delta. |
| **Volume** | A governed folder for non-tabular files: managed (UC storage) or external (on an external location). |

**In this project:** Free Edition cannot create storage credentials or external locations, so
landing files go to a **managed volume**, and all Bronze/Silver/Gold tables are **managed Delta tables**.
On a paid workspace, `landing_root` would point to `s3://<bucket>/raw` via an external location.

## 5. When to write directly to Databricks tables instead of S3

| Write to S3 / files | Write directly to Delta tables |
|---|---|
| Data from external source systems (files, exports, extracts) | Data produced inside the platform (Bronze → Silver → Gold) |
| Needs to be kept as the original raw copy for replay/audit | Framework metadata: config, state, logs |
| Shared with tools outside Databricks | Reference data maintained by the team (small seeds) |
