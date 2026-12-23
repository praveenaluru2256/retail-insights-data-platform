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
| `--zip` | off | also create `retail_pos_deliveries.zip` (for CloudShell → S3 only) |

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

One day at a time: `python -m data_generator.delivery --day N` builds that day's zip (`raw/<system>/...`, day 0 =
baseline). In CloudShell: unzip, `aws s3 cp raw s3://<bucket>/raw --recursive`, then
`python3 scripts/s3_volume_sync.py sync` to bring the files into the Databricks volume.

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

1. **S3 (the source)** – AWS CloudShell (free, region us-east-2): `Actions` → `Upload file` →
   `retail_pos_delivery_<YYYYMMDD>.zip` (from `python -m data_generator.delivery --day N`), then:
   ```bash
   unzip -q -o retail_pos_delivery_20260109.zip -d d && aws s3 cp d/raw s3://praveen-retail-insights-raw-400399/raw --recursive
   rm -rf d retail_pos_delivery_20260109.zip
   ```
2. **Databricks volume** – CloudShell: `python3 s3_volume_sync.py sync` (copies the new raw files; no zip upload).
3. Run `notebooks/stage/02_load_stage.py`, then `python3 s3_volume_sync.py mirror` (archive/error moves in S3).

See [`docs/s3-volume-sync.md`](../docs/s3-volume-sync.md).

## Tests

```bash
pytest tests/test_data_generator.py -q
```
