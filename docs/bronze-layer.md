# 🟤 Bronze layer

> **Purpose:** one row per business key – the latest version – merged from stage with CDC and soft deletes.
> Previous: [stage](stage-layer.md) · Next: [silver](silver-layer.md)

```mermaid
flowchart LR
    S[("🟣 stage_&lt;system&gt;.&lt;object&gt;<br/>every version")] -- "LH_LOADED_DTS (epoch ms) &gt; watermark<br/>one batch at a time" --> V["latest version per key<br/>row_number()"]
    V --> H["md5 hashes<br/>LH_KEY_HASH · LH_ROW_HASH"]
    H --> MG{"MERGE on business key"}
    MG -- "new key" --> I["INSERT"]
    MG -- "row hash changed" --> U["UPDATE"]
    MG -- "IS_DELETED = true" --> D["soft DELETE<br/>LH_IS_DELETED"]
    I & U & D --> B[("bronze_&lt;system&gt;.&lt;object&gt;<br/>CDF on · CLUSTER BY key")]
    B --> Q["✅ 9 DQ checks"]
    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef vol fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    class S stage
    class V,H,MG,I,U,B bronze
    class D bad
    class Q meta
```

| At a glance | |
|---|---|
| Tables | 10, in 8 schemas `bronze_<system>` |
| Grain | one row per business key (inventory: store + product) |
| Watermark | epoch ms of the stage `LH_LOADED_DTS` of the last batch merged – `object_state` layer BRONZE |
| Function | `get_increment_bronze` (`src/retail_insights/macros/bronze.py`) |
| Job | `bronze_load` every hour at :20 – see [lakeflow-jobs.md](lakeflow-jobs.md) |

---

Bronze holds **one row per business key: the latest version**, merged from stage with CDC.
Stage keeps every delivered version (append-only); bronze answers "what does the source hold now", including
which records the source deleted (soft deletes). Silver builds SCD Type 1 / Type 2 history on top of it.

```
stage_<system>.<table>   (every version; LH_BATCH_ID per run, LH_LOADED_DTS = when stage loaded the row)
        │  stage batches not merged yet: unix_millis(LH_LOADED_DTS) > object_state.watermark (layer BRONZE)
        ▼  per stage batch (oldest first) and delivered file: newest version per key → MERGE (INSERT / UPDATE / soft DELETE)
bronze_<system>.<table>  (one row per business key: LH columns + business columns as in stage)
```

## Configuration: `object_config`, layer BRONZE

Every object has a BRONZE row next to its STAGE row in `metadata.object_config` (key `object_id, layer`,
seeded by `sql/metadata/02_seed_object_config.sql`). The bronze notebook reads everything from it:

| Column | BRONZE row (customers) |
|---|---|
| `source_format` | `delta` |
| `source_location` | `retail_insights.stage_salesforce.customers` (the stage table) |
| `target_table` | `retail_insights.bronze_salesforce.customers` |
| `business_key` | `CUSTOMER_ID` (inventory: `STORE_ID,PRODUCT_ID`) |
| `delta_column` | `LH_LOADED_DTS` – the watermark column (when stage loaded the row; watermark in epoch ms) |
| `last_run_id`, `last_execution_status` | written by each bronze run (SUCCESS / FAILED / ERROR); `RELOAD` set by hand |

The record **version** compared by the MERGE is the stage delta column of the STAGE row (`SYSTEMMODIFIEDDATE` for
customers, `LASTMODIFIEDDATE` otherwise), in epoch ms (`LH_DELTA_MS`).

## Tables

`retail_insights.bronze_<system>.<table>`, one schema per source system (like stage), created by
`sql/bronze/bronze_<system>/<table>.sql` (run once in the SQL Editor, like every DDL). Schemas:
`sql/setup/01_create_catalog_schemas.sql`.

| Bronze table | Business key | Stage table |
|---|---|---|
| bronze_sap_ariba.suppliers | SUPPLIER_ID | stage_sap_ariba.suppliers |
| bronze_workday.stores | STORE_ID | stage_workday.stores |
| bronze_salesforce_mc.promotions | PROMOTION_ID | stage_salesforce_mc.promotions |
| bronze_salesforce.customers | CUSTOMER_ID | stage_salesforce.customers |
| bronze_sap_s4hana.products | PRODUCT_ID | stage_sap_s4hana.products |
| bronze_oracle_xstore.orders | ORDER_ID | stage_oracle_xstore.orders |
| bronze_oracle_xstore.order_items | ORDER_ITEM_ID | stage_oracle_xstore.order_items |
| bronze_adyen.payments | PAYMENT_ID | stage_adyen.payments |
| bronze_oracle_xstore.returns | RETURN_ID | stage_oracle_xstore.returns |
| bronze_manhattan_wms.inventory | STORE_ID + PRODUCT_ID | stage_manhattan_wms.inventory |

Each table: informational `PRIMARY KEY` on the business key, `CLUSTER BY` the business key (fast MERGE), and
Change Data Feed on (`delta.enableChangeDataFeed`), so silver can read only the rows bronze changed.

## Columns

18 LH columns first, then the business columns exactly as in stage (STRING, same names and order), which include
`CREATED_AT`, `IS_ACTIVE` (where the source has it), `IS_DELETED`, `SYSTEMMODIFIEDDATE` and `LASTMODIFIEDDATE`.

| # | Column | Type | Meaning |
|---|---|---|---|
| 1 | `LH_ROW_ID` | BIGINT | Record sequence number 1, 2, 3 ... unique within the table; given when the key is first inserted and kept on every update |
| 2 | `LH_KEY_HASH` | STRING | MD5 of the business key value(s) joined with \| (e.g. md5('C000123')) |
| 3 | `LH_ROW_HASH` | STRING | MD5 of all business columns joined with \|\| : changes when any business value changes |
| 4 | `LH_BATCH_ID` | INT | 5-digit batch of the bronze run that last changed the row (metadata.batch_log) |
| 5 | `LH_STAGE_BATCH_ID` | INT | Stage LH_BATCH_ID of the version held |
| 6 | `LH_STAGE_ROW_ID` | BIGINT | Stage LH_ROW_ID of the version held (lineage back to the stage row) |
| 7 | `LH_SOURCE_SYSTEM` | STRING | System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA |
| 8 | `LH_SOURCE_FILE_NAME` | STRING | Source feed (object), e.g. customers |
| 9 | `LH_SOURCE_FILE_PATH` | STRING | Archive path of the delivery the version came from (stage LH_SOURCE_FILE_PATH) |
| 10 | `LH_SRC_CHANGE_DTS` | TIMESTAMP | When the record changed in the source (stage LH_SRC_CHANGE_DTS) |
| 11 | `LH_DELTA_MS` | BIGINT | Version: the source delta column (object_config STAGE delta_column) in epoch milliseconds |
| 12 | `LH_OPERATION_CHANGE` | STRING | Last change applied by the MERGE: INSERT \| UPDATE \| DELETE |
| 13 | `LH_IS_DELETED` | BOOLEAN | true = deleted in the source (soft delete: the row is kept) |
| 14 | `LH_IS_ACTIVE` | BOOLEAN | true = not deleted and the business IS_ACTIVE (when the table has one) is not false |
| 15 | `LH_IS_CURRENT` | BOOLEAN | true = the row holds the current version of the key (always true in bronze: one row per key; silver SCD2 keeps history rows with false) |
| 16 | `LH_CREATED_DTS` | TIMESTAMP | When the key was first inserted into bronze |
| 17 | `LH_UPDATED_DTS` | TIMESTAMP | When the row was last changed by a MERGE |
| 18 | `LH_DELETED_DTS` | TIMESTAMP | When the source delete was applied (NULL while the key exists) |

**Hashes.** `LH_KEY_HASH = md5(concat_ws('|', <key columns>))`, e.g. `md5('C000123')`; `LH_ROW_HASH` = md5 of every
business column joined with `||` (NULL written as `<NULL>`). Silver can compare `LH_ROW_HASH` to detect a change
without comparing every column, and join on `LH_KEY_HASH`.

**LH_ROW_ID.** A new key gets `max(LH_ROW_ID) + 1, 2, …` (in stage row order); an update keeps the row's id, so
`LH_ROW_ID` identifies the record for its whole life in bronze. A BRONZE RELOAD numbers the rows from 1 again.

## Load (`get_increment_bronze` in `src/retail_insights/macros/bronze.py`)

0. **Reload** – BRONZE row `last_execution_status = 'RELOAD'`: `TRUNCATE` the bronze table, watermark 0.
1. **New stage batches** – stage rows with `unix_millis(LH_LOADED_DTS) > object_state.watermark` (layer BRONZE),
   one stage `LH_BATCH_ID` at a time, oldest first.
2. **Latest version per key** in each delivered file of the batch (`LH_SOURCE_FILE_PATH`, in delivery order) – delta column in epoch ms, then `LH_ROW_ID`; rows without a key skipped. One MERGE per file: an hourly batch holds one file, a stage RELOAD batch holds every archived file, and merging them one by one keeps each version as its own bronze commit, so silver SCD2 still sees every change.
3. **MERGE** on the business key:

| Bronze has the key? | Incoming version | Result | `LH_OPERATION_CHANGE` |
|---|---|---|---|
| no | not deleted | INSERT, new `LH_ROW_ID` | INSERT |
| no | deleted | INSERT as deleted | DELETE |
| yes | newer, not deleted | UPDATE | UPDATE (INSERT when the key was deleted before) |
| yes | newer, deleted | soft delete: `LH_IS_DELETED`, `LH_IS_ACTIVE = false`, `LH_DELETED_DTS` | DELETE |
| yes | same or older | nothing | – |

"Newer" = higher `LH_DELTA_MS`, or the same ms from a later stage batch with a different `LH_ROW_HASH`.

4. **Watermark** – after each batch, `object_state` (BRONZE): `watermark` = the batch's latest `LH_LOADED_DTS` in
   epoch ms (e.g. `1798471200123`; read it with `timestamp_millis(watermark)`), `delta_column = LH_LOADED_DTS`.
   An older watermark that still holds a stage batch id (`delta_column = LH_BATCH_ID`) is converted on the next run
   to the load time of the last batch it had merged, so nothing is merged twice. A failure stops at that batch; the next run starts from it again
   (self-healing), and because step 3 ignores versions bronze already holds, replaying a batch changes nothing.

One `execution_log` row per stage batch (rows inserted / updated / deleted by its MERGE). A stage RELOAD loads the rows
again with a new `LH_BATCH_ID` and a new `LH_LOADED_DTS`, so bronze re-reads them automatically and changes nothing that is already current.

**Deletes.** Sources deliver a deleted record once, as its last image with `IS_DELETED = true` and
`LASTMODIFIEDDATE` = when it was deleted (stage sets `LH_DELETE_FLAG`). Older archived files carry `cdc_op = D`
instead; stage turns that into the same `IS_DELETED` / `LH_DELETE_FLAG`.

**Rebuild a bronze table:**

```sql
UPDATE retail_insights.metadata.object_config SET last_execution_status = 'RELOAD'
WHERE object_name = 'CUSTOMERS' AND layer = 'BRONZE';
```

The next bronze run empties the table and merges every stage row again. The STAGE row is not touched.

## Data quality (`tests/validation/bronze_checks.py`)

9 ERROR rules per table, written to `metadata.dq_rules` by the MERGE at the end of
`sql/bronze/bronze_<system>/<table>.sql` (`rule_id = bronze.<table>.<check>`, `target_table` = the bronze table):

| Rule | Checks |
|---|---|
| `not_null` | business key filled |
| `unique` (key) | one row per business key |
| `unique` (LH_ROW_ID) | one row per `LH_ROW_ID` |
| `accepted_values` | `LH_OPERATION_CHANGE` in INSERT / UPDATE / DELETE |
| `expression` (flags_consistent) | deleted ⇒ not active and `LH_DELETED_DTS` set; not deleted ⇒ no `LH_DELETED_DTS`; `LH_IS_CURRENT` |
| `expression` (key_hash) | `LH_KEY_HASH = md5(concat_ws(chr(124), key))` (chr(124) = `\|`) |
| `stage_to_bronze` | bronze rows = distinct business keys in the stage rows merged (`unix_millis(LH_LOADED_DTS)` ≤ watermark) |
| `latest_version` | every key holds the newest stage version (same `LH_ROW_HASH`) |
| `soft_deletes` | `LH_IS_DELETED` = the latest stage version's `LH_DELETE_FLAG` |

Results go to `dq_results`, one summary per table and run to `dq_logs` (`delta_column = LH_LOADED_DTS`,
`files_checked` = stage batches merged). A failed rule fails the task and writes `execution_error` +
`error_notification`, the same as stage.

## Job `bronze_load` (`jobs/bronze_load.yml`)

10 notebook tasks (`notebooks/bronze/bronze_<system>/<table>.py`), parents before children, serverless performance
optimized, hourly schedule at :20 America/Chicago, no retries. It is one of three separate jobs:

| Job | Tasks | Schedule (CST, every hour) |
|---|---|---|
| `landing_load` | `put_delivery_s3` → S3 `raw/` + landing volume | :00 |
| `stage_load` | 10 stage tables | :05 |
| `bronze_load` | 10 bronze tables | :20 |

Because each bronze table merges every stage row it has not merged yet, the job can run once a day or after several
stage days.

## Check

```sql
SELECT c.object_name, c.layer, c.target_table, c.business_key, s.delta_column, s.watermark,
       c.last_run_id, c.last_execution_status
FROM retail_insights.metadata.object_config c
JOIN retail_insights.metadata.object_state s USING (object_id, layer)
ORDER BY c.object_id, c.layer;

SELECT LH_OPERATION_CHANGE, LH_IS_DELETED, LH_IS_ACTIVE, count(*), max(LH_ROW_ID)
FROM retail_insights.bronze_salesforce.customers GROUP BY ALL;
```

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
