# Data Generator

Generates the retail source dataset: a baseline delivery (all rows as of 2025-12-31) plus daily CDC
deliveries, in CSV, JSON Lines and Parquet, laid out exactly as the source systems drop them into the
bucket's `raw/<system>/` folders.

See [`docs/source-data-model.md`](../docs/source-data-model.md) for entities, keys and the
deliberate data-quality problems.

## Run it

```bash
pip install -r data_generator/requirements.txt
python -m data_generator.generate --output-dir ./data --zip
```

| Option | Default | Meaning |
|---|---|---|
| `--output-dir` | `data` | where `deliveries/` and `_metadata/` are written (git-ignored) |
| `--seed` | `42` | same seed → same data |
| `--incremental-days` | `7` | number of daily CDC folders after 2025-12-31 |
| `--no-row-issues` | off | skip dirty rows |
| `--no-bad-files` | off | skip file-level failures |
| `--zip` | off | also create `retail_pos_deliveries.zip` (a portable copy of all deliveries) |

Runtime: about 30 seconds. Output: 70 files, about 1.5 MB zipped.

## Output

```
data/
├── deliveries/2025-12-31/raw/<system>/<entity>.<ext>   baseline delivery
├── deliveries/2026-01-0N/raw/<system>/<entity>.<ext>   daily CDC deliveries (e.g. raw/salesforce/customers.csv)
├── _metadata/files.csv        every file: system, delivery date, rows, inserts, updates, deletes, bytes
├── _metadata/row_issues.csv   dirty rows injected on purpose
├── _metadata/bad_files.csv    files the file checks must route to error/
└── retail_pos_deliveries.zip  (with --zip)
```

One day at a time: `notebooks/landing/put_delivery_s3` (Databricks) writes that day's files into
`s3://<bucket>/raw/<system>/` and the landing volume (day 0 = baseline 2025-12-31, day 9 = 2026-01-09). Locally,
`python -m data_generator.delivery --day N` builds the same day as a zip.

### Delivered file layout (`source_layout.py`)

A delivered file has **exactly the stage table's business columns** – same names, same order – and nothing else:

| Rule | Example |
|---|---|
| File name `<object>_<YYYYMMDD>.<ext>` | `raw/salesforce/customers_20260113.csv` |
| Column names UPPER CASE | `customer_id` → `CUSTOMER_ID` |
| `IS_DELETED` right before `SYSTEMMODIFIEDDATE` | `true` for a record deleted in the source, else `false` |
| `SYSTEMMODIFIEDDATE` right before `LASTMODIFIEDDATE` | source change time / record last-modified time |
| No LH columns | Stage adds `LH_*` |
| No CDC columns, no `loyalty_tier` | `cdc_op`, `cdc_ts` stay inside the simulator |
| Deleted records delivered once | last known image, `IS_DELETED = true`, `LASTMODIFIEDDATE` = deletion time (bronze soft-deletes them) |

The simulator keeps its internal columns (`updated_at`, `cdc_op`, …) so the generated history and the random seed
are unchanged; the conversion happens only when a day is packaged (`build_delivery`).

## How the code is organised

| Module | Responsibility |
|---|---|
| `settings.py` | volumes, dates, file format and business key per entity |
| `reference_data.py` | names, cities, categories, brands, reasons |
| `entities.py` | historical state: master data, orders/items/payments, returns, inventory |
| `cdc.py` | `IncrementalSimulator`: daily inserts, updates and deletes that build on each other |
| `quality.py` | row-level dirty data and file-level bad files |
| `writer.py` | landing path + CSV / JSON Lines / Parquet writers |
| `generate.py` | command-line entry point |

## Getting the files to S3 and Databricks

Files arrive one delivery at a time, as the source systems would send them (same names every day):

1. `notebooks/landing/put_delivery_s3` – generates the next day into `s3://<bucket>/raw/<system>/` and the
   landing volume `raw/<system>/` (`day` empty = next day; a day is delivered once; files still waiting in
   `raw/` are never overwritten).
2. `notebooks/stage/<schema>/<table>` – one notebook per stage table; each loads its new rows and moves its file to
   `archive/` in the volume (the next `put_delivery_s3` applies the moves to S3).

See [`docs/s3-volume-sync.md`](../docs/s3-volume-sync.md).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
