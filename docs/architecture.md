# Architecture – Retail Insights Data Platform

## 1. Overview

Source files are generated, stored in **AWS S3** as the system of record, mirrored into a
**Unity Catalog Volume**, and processed through **Bronze → Silver → Gold** Delta tables on
Databricks. A metadata-driven framework in the `metadata` schema drives every load.
Power BI reads from Gold.

```
Generator ─▶ S3 raw/ ─▶ UC Volume landing ─▶ Bronze ─▶ Silver ─▶ Gold ─▶ Power BI
                                   ▲             ▲         ▲        ▲
                                   └──── metadata.object_config / object_state / logs ────┘
```

## 2. AWS S3 design

**Bucket:** `praveen-retail-insights-raw-400399` (region `us-east-2`) — setup steps: [`setup-s3.md`](setup-s3.md)

| Setting | Value | Why |
|---|---|---|
| Block all public access | On | Raw data is never public |
| Versioning | On | Recover from accidental overwrite / delete |
| Default encryption | SSE-S3 | Encryption at rest at no cost |
| Lifecycle | `expire-noncurrent-versions-30d`: delete noncurrent versions after 30 days, remove expired delete markers, abort incomplete multipart uploads after 7 days | Keep storage cost near $0 |

**Folder layout** (ADR-020) – one folder per system of record, file names without dates:

```
s3://<bucket>/
├── raw/                                   # incoming files, waiting to be loaded
│   ├── salesforce/customers_20260113.csv
│   ├── salesforce_mc/promotions_<YYYYMMDD>.json
│   ├── sap_s4hana/products_20260113.json
│   ├── sap_ariba/suppliers_<YYYYMMDD>.csv
│   ├── workday/stores_<YYYYMMDD>.csv
│   ├── oracle_xstore/orders_20260113.parquet, order_items_20260113.parquet, returns_20260113.json
│   ├── adyen/payments_20260113.csv
│   └── manhattan_wms/inventory_20260113.csv
├── archive/<system>/<YYYY>/<MM>/<DD>/<object>_<YYYYMMDD>.<ext>   # loaded (processing date)
└── error/<system>/<YYYY>/<MM>/<DD>/<file>             # rejected by the file checks (processing date)
```

Design choices:
- The system folder = `object_config.landing_subpath` (`raw/<lower(source_system)>`) = the stage schema
  (`stage_<system>`), so a file's owner is obvious end to end.
- File names carry the delivery date: `<object>_<YYYYMMDD>.<ext>` (ADR-026). A stage notebook loads every waiting
  file of its table, oldest first. Files delivered before ADR-026 are named `<object>.<ext>`.
- File columns = the stage table's business columns (same names and order); Stage only adds the LH columns.
- Mixed formats (CSV, JSON, Parquet) deliberately exercise the framework's format handling.

The Unity Catalog volume `retail_insights.landing.raw_files` shows exactly this layout. On Free Edition it is
kept in step by `put_delivery_s3` (writes each delivery to S3 and the volume, and first applies the previous
load's archive/error moves to S3); the Stage models read only the volume; on a paid workspace it is an external volume on the
bucket – see [s3-volume-sync.md](s3-volume-sync.md).

### File naming convention

```
raw/<system>/<object>.<ext>        e.g. raw/salesforce/customers.csv, raw/oracle_xstore/orders.parquet
```

### File routing: raw → archive or error

Every file is validated **before** its rows are read. The result decides where it goes:

```
                     ┌── all checks pass ──▶ load into Stage ──▶ success ──▶ archive/<system>/YYYY/MM/DD/
raw/<system>/<file> ─┤                                         └─ failure ─▶ stays in raw/ (retried next run)
                     └── any check fails ─▶ error/<system>/YYYY/MM/DD/  + row in metadata.execution_error
```

| # | File-level check | Example that fails → `error/` |
|---|---|---|
| 1 | Name is `<object>.<ext>` for an object configured for that system folder | `payment.csv`, `customers_20260231.csv`, `raw/sap/products.json`, a file in a sub-folder |
| 2 | Extension matches the format configured for the object | `orders.csv` where config expects `.parquet` |
| 3 | File is not empty (size > 0) | 0-byte `stores.csv` |

Rules:
- **`error/`** is only for **file-level** problems. Bad **rows** inside a valid file (nulls, bad values,
  duplicates) do not move the file; Silver handles them.
- **`archive/`** receives a file only **after** its load commits successfully. Its archive path is its
  identity: `LH_SOURCE_FILE_PATH` and `execution_log.source_file`.
- A file whose load **fails at runtime** stays in `raw/` so the next run retries it.
- Each rejected file gets a `metadata.execution_error` row (`FILE_VALIDATION`, `FILE_CHECK_<n>`; files that match no
  object are logged as `unrecognised`).
- To reprocess a fixed file: put the corrected file back under `raw/<system>/` and rerun.

## 3. Unity Catalog design

```
retail_insights                (catalog)
├── landing   → raw_files      (managed volume: landing files)
├── bronze                     (raw Delta + _ingest metadata, CDC op column)
├── silver                     (cleansed, conformed, DQ-validated)
├── gold                       (dim_*, fact_*, agg_*, vw_*)
└── metadata                   (object_config, object_state, execution_log,
                                execution_error, error_notification)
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
