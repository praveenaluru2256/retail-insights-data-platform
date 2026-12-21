# Data Generator

Generates the `retail_pos` source dataset: a 2025 historical full load plus 7 days of CDC
incremental files, in CSV, JSON Lines and Parquet, in the exact S3 / volume landing layout.

See [`docs/source-data-model.md`](../docs/source-data-model.md) for entities, keys and the
deliberate data-quality problems.

## Run it

```bash
pip install -r data_generator/requirements.txt
python -m data_generator.generate --output-dir ./data --zip
```

| Option | Default | Meaning |
|---|---|---|
| `--output-dir` | `data` | where `raw/` and `_metadata/` are written (git-ignored) |
| `--seed` | `42` | same seed → same data |
| `--incremental-days` | `7` | number of daily CDC folders after 2025-12-31 |
| `--no-row-issues` | off | skip dirty rows |
| `--no-bad-files` | off | skip file-level failures |
| `--zip` | off | also create `retail_pos_landing.zip` (the `raw/` folder) |

Runtime: about 30 seconds. Output: 70 files, about 1.5 MB zipped.

## Output

```
data/
├── raw/retail_pos/<entity>/load_type=full/load_date=2025-12-31/<entity>_20251231.<ext>
├── raw/retail_pos/<entity>/load_type=incremental/load_date=2026-01-0N/<entity>_2026010N.<ext>
├── _metadata/files.csv        every file: rows, inserts, updates, deletes, bytes
├── _metadata/row_issues.csv   dirty rows injected on purpose
├── _metadata/bad_files.csv    files Bronze must route to error/
└── retail_pos_landing.zip
```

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

1. **S3 (system of record)** – either option keeps the folder structure:
   - **Console:** bucket root → `Upload` → **Add folder** → select `data/raw` → Upload.
   - **AWS CloudShell** (free, in the console, region us-east-2): `Actions` → `Upload file` →
     `retail_pos_landing.zip`, then:
     ```bash
     unzip -q -o retail_pos_landing.zip -d landing
     aws s3 cp landing/raw s3://praveen-retail-insights-raw-400399/raw --recursive --only-show-errors
     aws s3 ls s3://praveen-retail-insights-raw-400399/raw/ --recursive | grep -v '/$' | wc -l   # expect 70
     rm -rf landing retail_pos_landing.zip
     ```
2. **Databricks volume:** Catalog Explorer → `retail_insights` → `landing` → `raw_files` →
   **Upload to this volume** → upload `retail_pos_landing.zip` into `_uploads/`.
3. Run `notebooks/landing/01_extract_landing_zip.py` to unpack it.
4. Run `sql/validation/phase2_landing_checks.sql`.

## Tests

```bash
pytest tests/test_data_generator.py -q
```
