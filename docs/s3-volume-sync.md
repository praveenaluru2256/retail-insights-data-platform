# S3 ↔ Databricks volume

## Daily flow (all in Databricks, ADR-022 / ADR-024)

| Step | Notebook | What happens |
|---|---|---|
| 1 | `notebooks/landing/put_delivery_s3` | applies the volume's `archive/` + `error/` moves to S3 (catch-up), then generates the next day → `s3://<bucket>/raw/<system>/<object>.<ext>` **and** volume `raw/<system>/<object>.<ext>` |
| 2 | `notebooks/stage/<schema>/<table>` (one per table) | reads its volume `raw/` file; loads new rows (delta column > watermark); moves the file to `archive/` in the volume |
| 3 | `notebooks/landing/sync_s3_archive` (last task of `stage_load`) | applies the volume's `archive/` + `error/` moves to S3 right away, then lists what still waits in S3 `raw/` and fails if a loaded file is stuck there |

The stage notebooks never talk to S3: the volume already has the delivery. The last task of `stage_load` brings S3
in step as soon as the tables are loaded (ADR-039), so S3 `raw/` only holds deliveries that are not loaded yet;
`put_delivery_s3` runs the same sync first as a safety net.

`put_delivery_s3` uses `boto3` with an IAM access key read from the Databricks secret scope `aws`
(`access_key_id`, `secret_access_key`) – code in `src/retail_insights/framework/s3_bridge.py`.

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
├── raw/<system>/<object>_<YYYYMMDD>.<ext>  <─ both ──>  (incoming)   e.g. raw/salesforce/customers_20260113.csv
├── archive/<system>/YYYY/MM/DD/<file>   ── mirror ─> (loaded)         e.g. archive/salesforce/2026/12/23/customers_20260113.csv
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

Dates in `archive/` and `error/` are the **processing date** (`run_date` of the stage notebook). File names
carry no date; a second file with the same name on the same day gets a time suffix (`customers_143005.csv`).

## Why a copy and not an external location

The enterprise design is an **external location** on the bucket and an **external volume** on top of it
(below). Databricks Free Edition does not support custom storage locations – storage-credential validation
fails at *Assume Role* – so `put_delivery_s3` writes each delivery to the bucket and the managed volume, and
`put_delivery_s3` applies the archive/error moves back to S3 (boto3, key in the secret scope). The pipeline code is identical either way
(it only sees `landing_root`).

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
`/Volumes/retail_insights/landing/raw_files_s3`; the file moves of the Stage models happen in S3 directly and
no copy or mirror is needed.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
