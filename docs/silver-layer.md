# ⚪ Silver layer

> **Purpose:** typed, cleaned business data with history (SCD2 for customers, products, stores; SCD1 for the rest),
> read from the bronze Change Data Feed, with a self-healing quarantine. Previous: [bronze](bronze-layer.md) ·
> Next: [gold](gold-layer.md)

```mermaid
flowchart LR
    B[("🟤 bronze table<br/>Change Data Feed")] -- "_commit_version &gt; watermark<br/>insert · update_postimage" --> K["one row per key<br/>per commit"]
    QR[("metadata.silver_quarantine<br/>OPEN · EXHAUSTED")] -- "retry every run" --> K
    K --> T["types · cleaning<br/>business columns"]
    T --> C{"reject rules +<br/>parent checks"}
    C -- "bad / missing parent" --> QR
    C -- valid --> SCD{"SCD type"}
    SCD -- "2" --> S2["close current version<br/>insert new version"]
    SCD -- "1" --> S1["update in place"]
    S2 & S1 --> SV[("silver_&lt;system&gt;.&lt;object&gt;<br/>LH_SK · effective dates")]
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    class B bronze
    class K,T,C,SCD,S2,S1,SV silver
    class QR bad
```

| At a glance | |
|---|---|
| Tables | 10, in 8 schemas `silver_<system>` |
| History | SCD2: customers, products, stores · SCD1: the other 7 |
| Watermark | last bronze commit version read – `object_state` layer SILVER |
| Function | `get_increment_silver` + the `SPEC` in each notebook (`src/retail_insights/macros/silver.py`) |
| Job | `silver_load` every hour at :40 – see [lakeflow-jobs.md](lakeflow-jobs.md) |

---

Silver turns bronze (latest version per key, every value a STRING) into **typed, cleaned business data with
history**: one schema per source system, `silver_<system>.<table>`, like stage and bronze.

```
bronze_<system>.<table>   (one row per key, STRING columns, Change Data Feed on)
        │  1. Change Data Feed: commits with _commit_version > object_state.watermark (layer SILVER)
        │     insert / update_postimage rows only, one row per key and commit
        │  2. retry metadata.silver_quarantine (self-healing, record level)
        │  3. load commit by commit; watermark = the commit version
        ▼  types → cleaning → business columns → validation → SCD1 / SCD2 MERGE  (bad rows → quarantine)
silver_<system>.<table>   (LH columns + typed business columns + business columns added by silver)
```

## Configuration

`metadata.object_config`, layer SILVER (one row per object): `source_location` = the bronze table,
`target_table` = the silver table, `business_key`, `scd_type` (2 = history, 1 = latest value),
`delta_column = _commit_version` (bronze Delta commit version). The **business logic** of each table is the `SPEC` in its notebook
(`notebooks/silver/silver_<system>/<table>.py`):

| Part | What it says |
|---|---|
| `columns` | (column, type, cleaning): read from the bronze column, parsed into DECIMAL / INT / DATE / TIMESTAMP / BOOLEAN, then cleaned, e.g. `upper({v})`, `lower({v})`, digits only, `coalesce({v}, 'Unknown')` |
| `derived` | business columns added by silver (SQL over the cleaned columns) |
| `reject_rules` | (reason, condition): a row where the condition is true goes to the quarantine |
| `parents` | the value must exist in the parent's silver table (any version), else the row waits in the quarantine |
| `enrich` | columns looked up from a parent's current row (returns: line total, order time) |

Dates accept `yyyy-MM-dd`, `MM/dd/yyyy` and timestamps; booleans accept true / false / 1 / 0 / Y / N. A value that is
filled but cannot be parsed rejects the row (`UNIT_COST is not a valid decimal: abc`).

## Tables and business rules

| Table | Key | History | Business columns added | Reject rules (→ quarantine) | Parents |
|---|---|---|---|---|---|
| silver_sap_ariba.suppliers | SUPPLIER_ID | SCD1 | `CONTACT_EMAIL_MISSING`, `IS_DOMESTIC`, `LEAD_TIME_BAND` | LEAD_TIME_DAYS must be >= 0; RATING must be between 0 and 5 | – |
| silver_workday.stores | STORE_ID | SCD2 | `IS_ONLINE`, `STORE_SIZE_BAND`, `OPENED_YEAR` | SQUARE_FEET must be >= 0 | – |
| silver_salesforce_mc.promotions | PROMOTION_ID | SCD1 | `DURATION_DAYS`, `START_YEAR_MONTH` | END_DATE must not be before START_DATE; DISCOUNT_PCT must be between 0 and 100 | – |
| silver_salesforce.customers | CUSTOMER_ID | SCD2 | `FULL_NAME`, `EMAIL_MISSING`, `EMAIL_DOMAIN`, `BIRTH_YEAR`, `SIGNUP_YEAR_MONTH` | DATE_OF_BIRTH must be in the past | – |
| silver_sap_s4hana.products | PRODUCT_ID | SCD2 | `MARGIN_AMOUNT`, `MARGIN_PCT`, `PRICE_BAND` | LIST_PRICE must be > 0; UNIT_COST must be >= 0 | suppliers |
| silver_oracle_xstore.orders | ORDER_ID | SCD1 | `ORDER_DATE`, `ORDER_HOUR`, `NET_AMOUNT`, `IS_PROMO_ORDER`, `IS_CANCELLED` | CUSTOMER_ID is required; STORE_ID is required; ORDER_TS is required; TOTAL_AMOUNT must be >= 0 | customers, stores (promotion is optional) |
| silver_manhattan_wms.inventory | STORE_ID + PRODUCT_ID | SCD1 | `STOCK_STATUS`, `REORDER_NEEDED` | QUANTITY_ON_HAND must be >= 0; REORDER_POINT must be >= 0 | stores, products |
| silver_oracle_xstore.order_items | ORDER_ITEM_ID | SCD1 | `GROSS_AMOUNT`, `LINE_TOTAL_MATCHES` | QUANTITY must be > 0; UNIT_PRICE must be >= 0 | orders, products |
| silver_adyen.payments | PAYMENT_ID | SCD1 | `PAYMENT_DATE`, `IS_SUCCESSFUL`, `IS_REFUNDED` | AMOUNT must be >= 0 | orders |
| silver_oracle_xstore.returns | RETURN_ID | SCD1 | `RETURN_DATE`, `DAYS_TO_RETURN`, `REFUND_EXCEEDS_LINE_TOTAL` | RETURN_QUANTITY must be > 0; REFUND_AMOUNT must be >= 0 | order_items, orders, products, customers |

The rules follow the data problems the source generator injects on purpose (`data_generator/quality.py`):
emails with spaces / upper case → trimmed and lower-cased; null emails kept and flagged (`EMAIL_MISSING`);
signup dates in MM/DD/YYYY parsed; null product category → `Unknown`; negative list price, end date before start
date, null order customer, quantity ≤ 0, negative payment amount and negative stock → quarantine;
lower-case payment methods → upper-case; refund above the line total → flagged (`REFUND_EXCEEDS_LINE_TOTAL`, WARN).
Mandatory relationships (customer, store, order, product) are hard parent checks; the optional promotion of an
order is not: a rejected promotion (e.g. PR005, end date before start date) would otherwise hold back every order
that used it. Gold links such orders to the unknown promotion (-1) and fixes the link once the promotion loads.
Silver keeps only deterministic columns (no age or "days since" – those depend on today and live in the gold views).

## Reading bronze: Change Data Feed (CDF)

Every bronze table is created with `delta.enableChangeDataFeed = true` (its DDL), so Delta records the rows each
commit changed. Silver reads only those rows instead of comparing batch ids:

```python
spark.read.option("readChangeFeed", "true").option("startingVersion", watermark + 1) \
          .option("endingVersion", latest).table(bronze_table)
```

| Step | What happens |
|---|---|
| Range | from the last bronze commit version loaded (`object_state.watermark`, layer SILVER) + 1 to the latest bronze version (`DESCRIBE HISTORY`); from version 0 when the silver table and its quarantine are empty (first load, RELOAD) |
| Rows | `insert` and `update_postimage` only: pre-images are skipped; bronze deletes are soft, so a delete arrives as an update with `LH_IS_DELETED = true` |
| No duplicates | one row per key and commit (latest `LH_DELTA_MS`, then highest `LH_ROW_ID`); commits load one at a time in order (SCD2 keeps a version per bronze commit); a key is never in the quarantine retry and in a new commit at the same time; MERGE by `LH_KEY_HASH` with `LH_ROW_HASH` change detection, so re-reading a commit (e.g. after a failure before the watermark moved) adds no row or version. DQ rules check one current row per key and one row per key + version |
| Watermark | the commit version after each commit; then the latest bronze version, so commits without rows (OPTIMIZE) are skipped next time |
| Self-healing | if the feed cannot be read for the range (old files removed by VACUUM, CDF turned on later, bronze re-created) the run loads a snapshot of bronze at its latest version instead - same current rows, only the intermediate SCD2 versions are skipped - and carries on |
| Lineage | `LH_BRONZE_COMMIT_VERSION` = the bronze commit a row was read from (plus `LH_BRONZE_BATCH_ID`, `LH_BRONZE_ROW_ID`) |

> **Known gap (stores).** The stage RELOAD of 2026-12-27 merged all stores files as one batch, so the one manager
> change of 2026-01-02 has no SCD2 version in silver / gold. ADR-046 prevents this for future reloads.

## Columns

18 LH columns first, then the typed business columns, then the business columns added by silver.

| # | Column | Type | Meaning |
|---|---|---|---|
| 1 | `LH_SK` | BIGINT | Surrogate key: one per row (SCD2: per version), 1, 2, 3 ... - the key gold dimensions use |
| 2 | `LH_KEY_HASH` | STRING | MD5 of the business key value(s) joined with \| (the same value as in bronze) |
| 3 | `LH_ROW_HASH` | STRING | MD5 of the business columns except SYSTEMMODIFIEDDATE / LASTMODIFIEDDATE (change detection) |
| 4 | `LH_VERSION` | INT | Version of the key: 1 for the first load, + 1 for each business change |
| 5 | `LH_EFFECTIVE_FROM` | TIMESTAMP | Start of the version: 1900-01-01 for version 1, else the change time in the source |
| 6 | `LH_EFFECTIVE_TO` | TIMESTAMP | End of the version: 9999-12-31 while current (SCD2: the start of the next version) |
| 7 | `LH_IS_CURRENT` | BOOLEAN | true = the current version of the key (SCD1: always true) |
| 8 | `LH_IS_DELETED` | BOOLEAN | true = deleted in the source (soft delete: the row is kept) |
| 9 | `LH_IS_ACTIVE` | BOOLEAN | true = not deleted and the business IS_ACTIVE (when the table has one) is not false |
| 10 | `LH_OPERATION_CHANGE` | STRING | Change that created the version: INSERT \| UPDATE \| DELETE |
| 11 | `LH_BATCH_ID` | INT | 5-digit batch of the silver run that last changed the row (metadata.batch_log) |
| 12 | `LH_BRONZE_BATCH_ID` | INT | Bronze LH_BATCH_ID of the version loaded (lineage) |
| 13 | `LH_BRONZE_ROW_ID` | BIGINT | Bronze LH_ROW_ID of the record (lineage) |
| 14 | `LH_BRONZE_COMMIT_VERSION` | BIGINT | Bronze Delta commit version the row was read from (Change Data Feed `_commit_version`) |
| 15 | `LH_SOURCE_SYSTEM` | STRING | System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA |
| 16 | `LH_SRC_CHANGE_DTS` | TIMESTAMP | When the record changed in the source (bronze LH_SRC_CHANGE_DTS) |
| 17 | `LH_CREATED_DTS` | TIMESTAMP | When the row was inserted into silver |
| 18 | `LH_UPDATED_DTS` | TIMESTAMP | When the row was last changed in silver |

## History: SCD2 and SCD1

Change detection uses `LH_ROW_HASH` (md5 of the business columns except `SYSTEMMODIFIEDDATE` / `LASTMODIFIEDDATE`).

- **SCD2** (customers, products, stores): a business change closes the current version
  (`LH_IS_CURRENT = false`, `LH_EFFECTIVE_TO` = the change time) and inserts a new one (`LH_VERSION + 1`,
  new `LH_SK`, `LH_EFFECTIVE_FROM` = the change time from the source). Version 1 starts at 1900-01-01, so it is valid
  for orders placed before the first load. A delete is a new version with `LH_IS_DELETED = true`.
- **SCD1** (the other 7 tables): the key's single row is updated in place (`LH_VERSION + 1`, same `LH_SK`).
- A bronze update without a business change (only the modified date moved) refreshes the tracking columns only.

## Self-healing

| Level | How |
|---|---|
| Commit | the watermark moves after every bronze commit, so a failed run resumes from the failed commit; a commit loaded twice changes nothing (same hash); an unreadable feed falls back to a bronze snapshot |
| Record | a rejected row goes to `metadata.silver_quarantine` with its reasons; **every run retries the waiting rows first** (a key with a new bronze commit is retried by that commit), with the current bronze version. A row loads as soon as it is valid – e.g. an order line waiting for its order, or a corrected record from the source – and its entry becomes `RESOLVED`. After 3 failed tries of the same version it is marked `EXHAUSTED` (WARN, still retried); a newer bronze version starts again at 1 |

```sql
SELECT object_name, status, attempts, business_key, reasons, first_seen_dts, resolved_dts
FROM retail_insights.metadata.silver_quarantine ORDER BY object_name, status;
```

**Rebuild a table:** `UPDATE retail_insights.metadata.object_config SET last_execution_status = 'RELOAD'
WHERE object_name = '<TABLE>' AND layer = 'SILVER'` – the next run empties it, clears its quarantine and reloads.

## Data quality (`tests/validation/silver_checks.py`)

10–13 rules per table in `metadata.dq_rules` (`rule_id = silver.<table>.<check>`), written by the MERGE at the end of
`sql/silver/silver_<system>/<table>.sql`: key filled, one current row per key, unique `LH_SK`, one row per key and
`LH_VERSION`,
`LH_OPERATION_CHANGE` values, SCD columns consistent, each reject rule holds for rows that are not deleted,
`bronze_to_silver` (every key of bronze at the watermark version - Delta time travel - is in silver or in the
quarantine), `latest_version` (current rows hold that bronze version), and `quarantine` (WARN: rows still waiting).

## Job `silver_load` (`jobs/silver_load.yml`)

10 tasks, parents before children (a child checks its parents in silver), serverless performance optimized, hourly
schedule at :40 America/Chicago, after `bronze_load` (:20).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
