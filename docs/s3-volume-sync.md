# S3 ↔ Databricks volume

## Daily flow (all in Databricks, ADR-022)

| Step | Notebook | What happens |
|---|---|---|
| 1 | `notebooks/landing/put_delivery_s3` | generates the next day → `s3://<bucket>/raw/<system>/<object>.<ext>` |
| 2 | `notebooks/stage/get_increment_stage` | S3 `raw/` → volume `raw/`; file checks; load (new batch); `archive/` + `error/` moves in the volume and in S3 |

Both use `boto3` with an IAM access key read from the Databricks secret scope `aws`
(`access_key_id`, `secret_access_key`) – code in `src/retail_insights/framework/s3_bridge.py`.
`scripts/s3_volume_sync.py` (CloudShell) still works but is no longer needed.

## One-time setup: IAM key limited to the bucket (AWS console, free)

1. AWS console → **IAM** → **Users** → **Create user** → name `databricks-retail-s3` → no console access → **Next**.
2. **Attach policies directly** → **Create policy** → **JSON** → paste (bucket only) → name `retail-insights-s3-bucket`:
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {"Effect": "Allow", "Action": ["s3:ListBucket"],
        "Resource": "arn:aws:s3:::praveen-retail-insights-raw-400399"},
       {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
        "Resource": "arn:aws:s3:::praveen-retail-insights-raw-400399/*"}
     ]
   }
   ```
3. Back on the user: attach `retail-insights-s3-bucket` → **Create user**.
4. User → **Security credentials** → **Create access key** → *Application running outside AWS* → **Create**.
5. Databricks: run `notebooks/landing/setup_aws_secret` and paste the two values into the hidden boxes.
   Never paste them into a cell, a widget, a file or Git. Rotate: create a new key, run the notebook again,
   then deactivate the old key in IAM.

---

# S3 source → Databricks landing volume

The **S3 bucket is the source** of the pipeline. The Databricks landing volume
`/Volumes/retail_insights/landing/raw_files` shows exactly the same folders and files.

```
s3://praveen-retail-insights-raw-400399/            /Volumes/retail_insights/landing/raw_files/
├── raw/<system>/<object>.<ext>          <── push ──  (incoming)       e.g. raw/salesforce/customers.csv
├── archive/<system>/YYYY/MM/DD/<file>   ── mirror ─> (loaded)         e.g. archive/salesforce/2026/01/08/customers.csv
└── error/<system>/YYYY/MM/DD/<file>     ── mirror ─> (rejected)       e.g. error/adyen/2026/01/03/payment.csv
```

| System folder | Objects |
|---|---|
| `salesforce` | customers.csv |
| `salesforce_mc` | promotions.json |
| `sap_s4hana` | products.json |
| `sap_ariba` | suppliers.csv |
| `workday` | stores.csv |
| `oracle_xstore` | orders.parquet, order_items.parquet, returns.json |
| `adyen` | payments.csv |
| `manhattan_wms` | inventory.csv |

Dates in `archive/` and `error/` are the **processing date** (`run_date` of `get_increment_stage`). File names
carry no date; a second file with the same name on the same day gets a time suffix (`customers_143005.csv`).

## Why a sync and not an external location

The enterprise design is an **external location** on the bucket and an **external volume** on top of it
(below). Databricks Free Edition does not support custom storage locations – storage-credential validation
fails at *Assume Role* – so on Free Edition `scripts/s3_volume_sync.py` keeps the managed volume a
file-for-file copy of the bucket. Nothing is uploaded as a zip; the pipeline code is identical either way
(it only sees `landing_root`).

## Daily routine (Free Edition)

1. A source system drops its files into `s3://…/raw/<system>/` (simulation: unzip a delivery built with
   `python -m data_generator.delivery --day N` in CloudShell and `aws s3 cp raw s3://<bucket>/raw --recursive`).
2. CloudShell: `python3 s3_volume_sync.py sync` – copies the new raw files into the volume.
3. Databricks: run `notebooks/stage/get_increment_stage.py` – loads them, moves them to `archive/` (or `error/`).
4. CloudShell: `python3 s3_volume_sync.py mirror` (or the next `sync`) – applies the same moves in S3.

`status` shows the counts per area and what `push` / `mirror` would do; every command accepts `--dry-run`.

### One-time setup

* Databricks: **Settings → Developer → Access tokens → Generate new token** (e.g. 30 days). Copy it.
* CloudShell: upload `scripts/s3_volume_sync.py` (Actions → Upload file). Run `python3 s3_volume_sync.py status`
  and paste the token at the hidden prompt – or `read -s DATABRICKS_TOKEN; export DATABRICKS_TOKEN` once per
  session. The token is never printed, stored or committed. AWS access uses CloudShell's own login.
* Cost: CloudShell, S3 requests of this size and the Databricks Files API are free / fractions of a cent.

## Production design: external location + external volume (paid workspace)

```sql
-- 1. IAM role in AWS (free): read/write on the bucket, trust policy for the Unity Catalog master role
--    with the storage credential's external ID (shown when the credential is created).
-- 2. Storage credential (Catalog Explorer → External data → Credentials) using that role ARN.
CREATE EXTERNAL LOCATION IF NOT EXISTS retail_insights_landing
  URL 's3://praveen-retail-insights-raw-400399/'
  WITH (STORAGE CREDENTIAL retail_insights_s3)
  COMMENT 'Retail Insights source bucket: raw/, archive/, error/';

CREATE EXTERNAL VOLUME IF NOT EXISTS retail_insights.landing.raw_files_s3
  LOCATION 's3://praveen-retail-insights-raw-400399/'
  COMMENT 'Source bucket as a volume - same layout, no copy';
```

Then set `storage.landing_root` in `config/environments/<env>.yaml` to
`/Volumes/retail_insights/landing/raw_files_s3`; the file moves of `get_increment_stage` happen in S3 directly and
the sync script is no longer needed.
