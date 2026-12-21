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
├── archive/                              # files loaded successfully (same sub-path as raw/)
└── error/                                # files rejected by file-level validation (quarantine)
```

Design choices:
- `load_type=` and `load_date=` partitions make full vs incremental loads and replays explicit.
- One folder per entity so each metadata-table row maps to one path.
- Mixed formats (CSV, JSON, Parquet) deliberately exercise the framework's format handling.

The Unity Catalog Volume `retail_insights.landing.raw_files` mirrors this layout exactly
(`raw/`, `archive/`, `error/`), so the same relative paths work in both places.

### File naming convention

```
raw/<source>/<entity>/load_type=<full|incremental>/load_date=<YYYY-MM-DD>/<entity>_<YYYYMMDD>.<ext>
```

Example: `raw/retail_pos/orders/load_type=incremental/load_date=2026-01-01/orders_20260101.parquet`

### File routing: raw → archive or error

Every file is validated **before** its rows are read. The result decides where it goes:

```
                 ┌── all checks pass ──▶ load into Bronze ──▶ success ──▶ archive/<same sub-path>
raw/<sub-path> ──┤                                          └─ failure ─▶ stays in raw/ (retried next run)
                 └── any check fails ─▶ error/<same sub-path>  + row in metadata.error_log
```

| # | File-level check | Example that fails → `error/` |
|---|---|---|
| 1 | File name matches `<entity>_<YYYYMMDD>.<ext>` | `orders-jan.parquet`, `order_20260101.parquet` |
| 2 | Entity in file name matches the entity folder | `customers_20260101.csv` under `orders/` |
| 3 | Date in file name is a real calendar date | `orders_20260231.parquet`, `orders_2026011.parquet` |
| 4 | Date in file name equals the `load_date=` folder | `orders_20260102` under `load_date=2026-01-01` |
| 5 | `load_date=` folder is a valid `YYYY-MM-DD` date and not in the future | `load_date=2026-13-01`, a date after today |
| 6 | `load_type=` is `full` or `incremental` | `load_type=delta` |
| 7 | Extension matches the format configured for the entity | `.csv` where config expects `.parquet` |
| 8 | File is not empty (size > 0) | 0-byte file |
| 9 | `load_type` fits the table's delivery mode (a `FULL_SNAPSHOT` table accepts only `load_type=full`) | `load_type=incremental` file for a FULL_SNAPSHOT table |

Rules:
- **`error/`** is only for **file-level** problems: name, date, path, format or an empty file.
  Bad **rows** inside a valid file (nulls, bad values, duplicates) do not move the file. They are
  written to rejected-record handling in Silver and counted as `rejected` in `execution_log`.
- **`archive/`** receives a file only **after** its load into Bronze commits successfully.
- A file whose load **fails at runtime** (cluster error, timeout) stays in `raw/` so the next run
  retries it. This keeps the pipeline idempotent.
- Moved files keep their full sub-path, e.g.
  `error/retail_pos/orders/load_type=incremental/load_date=2026-01-02/orders_20260231.parquet`,
  so nothing is lost and the original location is obvious.
- Each rejected file gets a `metadata.error_log` row: file path, entity, check number,
  error message, run ID and timestamp. A notification is raised (Phase 7).
- To reprocess a fixed file: correct it, put it back under `raw/` and rerun. The watermark and
  file tracking prevent double loading.

## 3. Unity Catalog design

```
retail_insights                (catalog)
├── landing   → raw_files      (managed volume: landing files)
├── bronze                     (raw Delta + _ingest metadata, CDC op column)
├── silver                     (cleansed, conformed, DQ-validated)
├── gold                       (dim_*, fact_*, agg_*, vw_*)
└── metadata                   (object_config, object_state, execution_log,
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
