# ☁️ S3 setup (AWS Console)

How the project bucket was created, all in the AWS console (no CLI). The only other AWS piece is an IAM user limited to
this bucket, whose access key lives in the Databricks secret scope `aws` – see [s3-volume-sync.md](s3-volume-sync.md).

| Item | Value |
|---|---|
| Bucket | `praveen-retail-insights-raw-400399` |
| Region | US East (Ohio) `us-east-2` |
| Bucket type | General purpose |
| Object ownership | ACLs disabled (bucket owner enforced) |
| Block all public access | On |
| Versioning | Enabled |
| Default encryption | SSE-S3, Bucket Key enabled |
| Default storage class | Standard |
| Lifecycle rule | `expire-noncurrent-versions-30d` |

## Step 1 – Create the bucket
1. AWS Console → **S3** → **Create bucket**. Confirm the region (top right) is **us-east-2**.
2. **Bucket type:** General purpose. **Bucket name:** `praveen-retail-insights-raw-400399`.
3. **Object Ownership:** ACLs disabled (recommended).
4. **Block Public Access:** keep **Block all public access** checked.
5. **Bucket Versioning:** Enable.
6. **Default encryption:** SSE-S3; Bucket Key: Enable.
7. Click **Create bucket**.

## Step 2 – Create folders
In the bucket, use **Create folder** (folder names cannot contain `/`, so create one level at a time):

```
raw/          ← delivered files waiting to be loaded: raw/<system>/<object>_<YYYYMMDD>.<ext>
archive/      ← loaded files: archive/<system>/YYYY/MM/DD/
error/        ← files rejected by the header checks: error/<system>/YYYY/MM/DD/
```

The `<system>` folders (`salesforce`, `salesforce_mc`, `sap_s4hana`, `sap_ariba`, `workday`, `oracle_xstore`, `adyen`,
`manhattan_wms`) and the date folders are created automatically by `put_delivery_s3` and the archive mirror, so only
the three top folders are needed (S3 creates "folders" on upload anyway).

## Step 3 – Lifecycle rule
**Management** → **Create lifecycle rule**:

1. **Name:** `expire-noncurrent-versions-30d`. **Scope:** Apply to all objects; tick the acknowledgment.
2. **Actions:**
   - Permanently delete noncurrent versions of objects → **30** days after objects become noncurrent.
   - Delete expired object delete markers.
   - Delete incomplete multipart uploads → **7** days.
3. Leave current versions untouched (no expiration).
4. **Create rule**.

Why: versioning protects against accidental overwrite/delete; the rule stops old versions and
abandoned uploads from accumulating cost.

## Step 4 – Validate
| Where | Expected |
|---|---|
| **Properties** → AWS Region | US East (Ohio) us-east-2 |
| **Properties** → Bucket Versioning | Enabled |
| **Properties** → Default encryption | SSE-S3 |
| **Permissions** → Block public access | Public access is blocked |
| **Management** → Lifecycle rules | `expire-noncurrent-versions-30d` · Enabled · Entire bucket |
| **Objects** → bucket root | `archive/`, `error/`, `raw/` |
| **Objects** → `raw/retail_pos/` | 10 entity folders |

File routing rules (what goes to `archive/` vs `error/`) are in
[`architecture.md`](architecture.md#file-routing-raw--archive-or-error).

## Cost
An empty bucket costs nothing. Storage for this project's data (well under 1 GB) costs a few
cents per month. No NAT gateway, EC2, Glue or other billable services are used.

## Troubleshooting
| Problem | Fix |
|---|---|
| "Bucket name already exists" | Bucket names are global; add or change the numeric suffix. |
| Bucket created in the wrong region | Region can't be changed; delete the empty bucket and recreate it in us-east-2. |
| "Folder names can't contain /" | Create nested folders one level at a time. |
| Console redirects to sign-in | The browser session expired; sign in again (IAM admin user preferred over root). |

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
