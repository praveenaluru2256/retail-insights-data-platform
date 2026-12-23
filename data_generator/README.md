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

One day at a time: `python3 -m data_generator.delivery --day N --to-s3` writes that day's files straight into
`s3://<bucket>/raw/<system>/` (day 0 = baseline 2025-12-31, day 9 = 2026-01-09). Without `--to-s3` it builds a zip.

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

**Databricks (recommended, no CloudShell):** `notebooks/landing/put_delivery_s3` generates the next day straight
into S3, then `notebooks/stage/get_increment_stage` pulls, loads and archives (see `docs/s3-volume-sync.md`).

Alternative – AWS CloudShell (free, region us-east-2, already signed in to AWS – no keys needed):

1. **S3 (the source)** – generate the day straight into the bucket's `raw/`:
   ```bash
   cd ~/retail && python3 -m data_generator.delivery --day 9 --to-s3
   ```
   `--dry-run` shows the uploads first. Files of an earlier delivery still waiting in `raw/` are never overwritten
   (load them first, or pass `--overwrite`).
2. **Databricks volume** – `python3 scripts/s3_volume_sync.py sync` (copies the new raw files into the volume).
3. Run `notebooks/stage/get_increment_stage.py`, then `python3 scripts/s3_volume_sync.py mirror` (archive/error moves in S3).

One-time CloudShell setup: put `data_generator/`, `config/environments/dev.yaml` and `scripts/s3_volume_sync.py`
in `~/retail` (same layout as the repo) and `pip3 install --user -r ~/retail/data_generator/requirements.txt`.

See [`docs/s3-volume-sync.md`](../docs/s3-volume-sync.md).

