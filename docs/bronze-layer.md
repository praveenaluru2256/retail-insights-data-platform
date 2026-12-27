# Bronze layer

Bronze holds **one row per business key: the latest version**, merged from the stage batches with CDC.
Stage keeps every delivered version (append-only); bronze answers "what does the source hold now", including
which records the source deleted (soft deletes). Silver builds SCD Type 1 / Type 2 history on top of it.

```
stage_<system>.<table>  (every version, LH_BATCH_ID per run)
        │  stage batches not merged yet: LH_BATCH_ID > object_state.watermark (layer BRONZE)
        ▼  per batch: newest version per key → MERGE (INSERT / UPDATE / soft DELETE)
bronze.<table>          (one row per business key, LH columns + business columns as in stage)
```

## Tables

`retail_insights.bronze.<table>`, created by `sql/bronze/<table>.sql` (run once in the SQL Editor, like every DDL).

| Table | Business key | Stage table |
|---|---|---|
| suppliers | SUPPLIER_ID | stage_sap_ariba.suppliers |
| stores | STORE_ID | stage_workday.stores |
| promotions | PROMOTION_ID | stage_salesforce_mc.promotions |
| customers | CUSTOMER_ID | stage_salesforce.customers |
| products | PRODUCT_ID | stage_sap_s4hana.products |
| orders | ORDER_ID | stage_oracle_xstore.orders |
| order_items | ORDER_ITEM_ID | stage_oracle_xstore.order_items |
| payments | PAYMENT_ID | stage_adyen.payments |
| returns | RETURN_ID | stage_oracle_xstore.returns |
| inventory | STORE_ID + PRODUCT_ID | stage_manhattan_wms.inventory |

Each table: informational `PRIMARY KEY` on the business key, `CLUSTER BY` the business key (fast MERGE), and
Change Data Feed on (`delta.enableChangeDataFeed`), so silver can read only the rows bronze changed.

## Columns

17 LH columns first, then the business columns exactly as in stage (STRING, same names and order), which include
`CREATED_AT`, `IS_ACTIVE` (where the source has it), `IS_DELETED`, `SYSTEMMODIFIEDDATE` and `LASTMODIFIEDDATE`.

| # | Column | Type | Meaning |
|---|---|---|---|
| 1 | `LH_BUSINESS_KEY` | STRING | business key value(s) joined with `\|` (e.g. `S001\|P0042`) |
| 2 | `LH_BATCH_ID` | INT | 5-digit batch of the bronze run that last changed the row (`metadata.batch_log`) |
| 3 | `LH_STAGE_BATCH_ID` | INT | stage `LH_BATCH_ID` of the version held (the bronze watermark counts these) |
| 4 | `LH_STAGE_ROW_ID` | BIGINT | stage `LH_ROW_ID` of the version held |
| 5 | `LH_SOURCE_SYSTEM` | STRING | system of record |
| 6 | `LH_SOURCE_FILE_NAME` | STRING | source feed (object) |
| 7 | `LH_SOURCE_FILE_PATH` | STRING | archive path of the delivery the version came from |
| 8 | `LH_SRC_CHANGE_DTS` | TIMESTAMP | when the record changed in the source |
| 9 | `LH_DELTA_MS` | BIGINT | the version: `object_config.delta_column` in epoch milliseconds |
| 10 | `LH_HASH_DIFF` | STRING | SHA-256 of all business columns (changes when any business value changes) |
| 11 | `LH_OPERATION_CHANGE` | STRING | last change applied: `INSERT` · `UPDATE` · `DELETE` |
| 12 | `LH_IS_DELETED` | BOOLEAN | true = deleted in the source (soft delete, the row stays) |
| 13 | `LH_IS_ACTIVE` | BOOLEAN | not deleted and the business `IS_ACTIVE` (when the table has one) is not false |
| 14 | `LH_IS_CURRENT` | BOOLEAN | the row holds the current version of the key — always true in bronze (one row per key); silver SCD2 history rows carry false |
| 15 | `LH_CREATED_DTS` | TIMESTAMP | when the key was first inserted into bronze |
| 16 | `LH_UPDATED_DTS` | TIMESTAMP | when a MERGE last changed the row |
| 17 | `LH_DELETED_DTS` | TIMESTAMP | when the source delete was applied (NULL while the key exists) |

Batch ids come from the one `metadata.batch_log` (one number per job run), so stage and bronze runs take turns:
e.g. stage 10020, bronze 10021, the next stage run 10022. The bronze watermark compares stage batch ids only.

## Load: `get_increment_bronze` (`src/retail_insights/macros/bronze.py`)

1. **Batches** – stage batches with `LH_BATCH_ID > object_state.watermark` (row `layer = 'BRONZE'`,
   `delta_column = 'LH_BATCH_ID'`), oldest first. An empty bronze table starts from batch 0.
2. **Latest per key** – within the batch, the newest version of each key: delta column (epoch ms) desc, then
   `LH_ROW_ID` desc. Rows without a business key are skipped (stage's `not_null` rule already fails on them).
3. **MERGE** on the business key:

   | Bronze has the key? | Stage version | Result | `LH_OPERATION_CHANGE` |
   |---|---|---|---|
   | no | not deleted | insert | `INSERT` |
   | no | deleted | insert as soft-deleted | `DELETE` |
   | yes | newer, not deleted | update | `UPDATE` (`INSERT` when the key had been deleted and comes back) |
   | yes | newer, deleted | update, `LH_IS_DELETED = true`, `LH_IS_ACTIVE = false`, `LH_DELETED_DTS` set | `DELETE` |
   | yes | same or older | nothing | – |

   *Newer* = larger `LH_DELTA_MS`, or the same `LH_DELTA_MS` from a later stage batch with different business values.
4. **Watermark** – after each batch `object_state` (BRONZE) watermark = that stage batch. One `execution_log` row per
   stage batch (`layer = BRONZE`, rows inserted / updated / deleted).

**Self-healing.** A failure stops at the stage batch that failed; its watermark was not moved, so the next run (or
Repair run) starts from that batch. Batches already merged are not merged twice, and replaying one changes nothing
(step 3 ignores versions bronze already holds).

**Deletes.** Sources deliver a deleted record once, as its last image with `IS_DELETED = true` and
`LASTMODIFIEDDATE` = when it was deleted (stage sets `LH_DELETE_FLAG`). Older archived files carry `cdc_op = D`
instead; stage turns that into the same `IS_DELETED` / `LH_DELETE_FLAG`.

**Rebuild a bronze table:** `TRUNCATE TABLE retail_insights.bronze.<table>` – the next run merges every stage batch
again from the first one. A stage RELOAD gives the reloaded rows a new stage batch: bronze re-reads them and changes
nothing that is already current.

## Data quality (`tests/validation/bronze_checks.py`)

7 ERROR rules per table, written to `metadata.dq_rules` by the MERGE at the end of `sql/bronze/<table>.sql`
(`rule_id = bronze.<table>.<check>`, `target_table = retail_insights.bronze.<table>`):

| Rule | Checks |
|---|---|
| `not_null` | business key filled |
| `unique` | one row per business key |
| `accepted_values` | `LH_OPERATION_CHANGE` in INSERT / UPDATE / DELETE |
| `expression` (flags_consistent) | deleted ⇒ not active and `LH_DELETED_DTS` set; not deleted ⇒ no `LH_DELETED_DTS`; `LH_IS_CURRENT` |
| `stage_to_bronze` | bronze rows = distinct business keys in the stage batches merged |
| `latest_version` | every key holds the newest stage version (same `LH_HASH_DIFF`) |
| `soft_deletes` | `LH_IS_DELETED` = the latest stage version's `LH_DELETE_FLAG` |

Results go to `dq_results`, one summary per table and run to `dq_logs` (`delta_column = LH_BATCH_ID`,
`files_checked` = stage batches merged). A failed rule fails the task and writes `execution_error` +
`error_notification`, the same as stage.

## Job `bronze_load` (`jobs/bronze_load.yml`)

Separate from `daily_load`: 10 notebook tasks (`notebooks/bronze/<table>.py`), parents before children, paused schedule
07:30 America/Chicago (daily_load is 06:30), no retries. Because each table merges every stage batch it has not merged
yet, the job can run once a day or after several stage days. `object_config` gets `last_layer = BRONZE` and the
outcome; a `RELOAD` waiting for stage is never overwritten by bronze.

## Check

```sql
SELECT c.object_name, s.layer, s.delta_column, s.watermark, s.last_loaded_run_id, c.last_layer, c.last_execution_status
FROM retail_insights.metadata.object_config c
JOIN retail_insights.metadata.object_state s USING (object_id)
ORDER BY c.object_id, s.layer;

SELECT LH_OPERATION_CHANGE, LH_IS_DELETED, LH_IS_ACTIVE, count(*) FROM retail_insights.bronze.customers GROUP BY ALL;
```
