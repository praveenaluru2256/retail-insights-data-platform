# ✅ Data quality and reconciliation

> Rules live in `metadata.dq_rules` (written by each table's DDL script), checks in [`tests/`](../tests), results in
> `metadata.dq_results` and `dq_logs`. **ERROR** fails the task; **WARN** is logged. Every layer runs its own checks.

```mermaid
flowchart LR
    R[("dq_rules<br/>per table")] --> RUN["tests/dq.py · DQRun"]
    RUN --> HC["header<br/>name · empty · columns"]
    RUN --> RC["reconciliation<br/>source ⇄ stage · sums"]
    RUN --> CC["column<br/>not_null · unique<br/>accepted_values · relationships"]
    RUN --> TC["row / table<br/>expressions · counts · freshness"]
    HC & RC & CC & TC --> RES[("dq_results · dq_logs")]
    RES --> SEV{"severity"}
    SEV -- "ERROR failed" --> F["❌ task fails<br/>execution_error + error_notification"]
    SEV -- "WARN failed" --> W["⚠️ logged, job continues"]
    SEV -- "passed" --> OK["✅"]
    classDef rule fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef chk fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    classDef warn fill:#FFF3BF,stroke:#F59F00,color:#1b1b1b
    class R,RES,OK rule
    class RUN,HC,RC,CC,TC,SEV chk
    class F bad
    class W warn
```

| Layer | Checks (`tests/`) |
|---|---|
| 🟣 Stage | `schema/header_checks.py`, `schema/column_tests.py`, `schema/row_table_checks.py`, `validation/reconciliation.py` |
| 🟤 Bronze | `validation/bronze_checks.py` – not_null, unique key, accepted_values, expressions, stage → bronze, latest version, soft deletes |
| ⚪ Silver | `validation/silver_checks.py` – generic column rules, one current row per key, bronze → silver, latest version, quarantine |
| 🟡 Gold | `validation/gold_checks.py` – generic rules (keys, SCD columns, dimension keys, amounts, unknown members) and row_count_match |

---

Every stage notebook checks its files and the rows it loads, and writes one result per check to
`retail_insights.metadata.dq_results`. The rules are rows in `retail_insights.metadata.dq_rules`.

| What | Where |
|---|---|
| Rule definitions (per table) | MERGE block at the end of each `sql/stage/<schema>/<table>.sql` → `metadata.dq_rules` |
| Rule + result tables | `sql/metadata/01_create_metadata_tables.sql` (tables 8 and 9) |
| Runner the notebooks call | `tests/dq.py` (`DQRun`) |
| Header, column, row, table checks | `tests/schema/` |
| Reconciliation (source ↔ stage, totals) | `tests/validation/` |
| Results | `metadata.dq_results` (one row per rule, per file or per run) |
| Summary | `metadata.dq_logs` (one row per table per run: passed / failed ERROR / failed WARN / skipped, `DQ_STATUS`) |
| Failures | `metadata.execution_error` (one row per failed ERROR rule, rejected file or load error) + `metadata.error_notification` (one per failed task) |

## When the checks run (inside each stage notebook)

```
for each waiting file (oldest first):
    0. HEADER rules            file name, not empty, columns          -> bad file to error/, table stops
    1-2. get_increment_stage   rows with LASTMODIFIEDDATE > watermark -> stage
    3. archive the file
    4. RECONCILIATION rules    source -> stage, stage -> source, sums (re-reads the archived file)
5. COLUMN / ROW / TABLE rules  on the rows this run loaded
   total_records               whole table vs the source_to_stage results in dq_results
6. save results -> metadata.dq_results, summary -> metadata.dq_logs
7. any failed ERROR rule       -> execution_error + error_notification, then the task fails
                                  (rows already loaded stay in stage)
```

## Severity

| Severity | What happens when the rule fails |
|---|---|
| `ERROR` | Results are saved, then the stage task fails (job failure email). Loaded rows stay in stage. |
| `WARN` | Logged in `dq_results` only; the job goes on. Used for the known dirty rows that Silver cleans. |

A rule can be switched off with `UPDATE retail_insights.metadata.dq_rules SET is_active = false WHERE rule_id = '...'`
(re-running the table's MERGE keeps that setting).

## Rule types (16)

### 1. Header / file level (`HEADER`, before the load)

| rule_type | Checks | On ERROR |
|---|---|---|
| `file_name_pattern` | name matches `^<object>(_[0-9]{8})?[.]<ext>$` and the date is real | file → `error/` |
| `not_empty` | the file has bytes and a header (a header-only file = "no changes" and passes) | file → `error/` |
| `header_match` | file columns = the table's business columns: none missing, none duplicated, none new | missing/duplicate → `error/`; **new** column → file stays in `raw/` with the `ALTER TABLE ... ADD COLUMNS` to run |
| `header_order` | csv only: columns in the table's order (WARN; JSON/parquet are matched by name) | – |

When a file fails, no later file of that table is loaded in the run, so the watermark never moves past the
bad file's rows.

### 2. Column level (`COLUMN`, dbt-style)

| rule_type | Checks |
|---|---|
| `not_null` | column is not NULL or blank |
| `unique` | `<key> + LASTMODIFIEDDATE` is unique in the table for the keys this run loaded (stage is append-only: a changed record arrives again, but the same version must never be loaded twice) |
| `ACCEPTED_VALUES` | column is one of `ACCEPTED_VALUES` (case-sensitive; NULL is left to `not_null`) |
| `relationships` | column exists in `ref_table.ref_column` (any version of the parent) |

### 3. Row level (`ROW`)

| rule_type | Checks |
|---|---|
| `EXPRESSION` | a SQL condition every row must meet, e.g. `try_cast(QUANTITY AS INT) > 0`, `TOTAL_AMOUNT = SUBTOTAL - DISCOUNT + TAX`, `SYSTEMMODIFIEDDATE <= LASTMODIFIEDDATE`, email format |

### 4. Table / batch level (`TABLE`)

| rule_type | Checks |
|---|---|
| `row_count` | the run loaded at least `THRESHOLD` rows |
| `row_count_change` | rows loaded within `THRESHOLD` (0.8 = 80%) of the average of the last 7 batches in the stage table, baseline batch left out (skipped until 3 exist) |
| `freshness` | newest LASTMODIFIEDDATE at most `THRESHOLD` hours older than the end of the date in the file name |

### 5. Reconciliation (`RECONCILIATION`)

| rule_type | Checks |
|---|---|
| `source_to_stage` | per file: source rows newer than the watermark (recounted from the archived file) = stage rows of the file = rows loaded; rows read = loaded + filtered |
| `stage_to_source` | per file: the archived file exists, still has the rows read, and every stage row points to a real file row (`LH_SOURCE_ROW_NUM`) |
| `sum_match` | per file: `SUM(amount)` of the new source rows = `SUM(amount)` in stage (orders TOTAL_AMOUNT, order_items LINE_TOTAL, payments AMOUNT, returns REFUND_AMOUNT, inventory QUANTITY_ON_HAND) |
| `total_records` | whole table: stage rows per (`LH_BATCH_ID`, `LH_SOURCE_FILE_PATH`) = the source rows its `source_to_stage` result recorded in `dq_results`, and the totals match (files loaded before the checks existed are reported, not failed) |

## Rules per table (227)

| Table | Rules | ERROR | WARN | Relationships |
|---|---|---|---|---|
| suppliers | 22 | 12 | 10 | – |
| stores | 22 | 12 | 10 | – |
| promotions | 20 | 12 | 8 | – |
| products | 22 | 13 | 9 | SUPPLIER_ID → suppliers |
| customers | 21 | 12 | 9 | – |
| orders | 26 | 17 | 9 | CUSTOMER_ID → customers, STORE_ID → stores, PROMOTION_ID → promotions |
| order_items | 23 | 17 | 6 | ORDER_ID → orders, PRODUCT_ID → products |
| payments | 24 | 15 | 9 | ORDER_ID → orders |
| returns | 25 | 18 | 7 | ORDER_ID, ORDER_ITEM_ID, PRODUCT_ID, CUSTOMER_ID |
| inventory | 22 | 16 | 6 | STORE_ID → stores, PRODUCT_ID → products |

`SELECT object_name, count(*) FROM retail_insights.metadata.dq_rules GROUP BY ALL` shows the live numbers.

The generator injects known dirty rows (lower-case payment methods, quantity 0, negative amounts, null emails,
upper-case emails with spaces...). Their rules are `WARN`: Stage keeps data as delivered and Silver cleans it.

The `stage_load` job runs a table only after the tables its `relationships` rules point to
(e.g. `order_items` after `orders` and `products`), so a child is never checked before its parent's file of the
same day is loaded.

## Adding or changing a rule

1. Edit the MERGE block at the end of the table's DDL script, e.g. `sql/stage/stage_workday/stores.sql`:
   ```sql
   ('stores.accepted_values.STATE', 'COLUMN', 'accepted_values', 'STATE', array('TX','IL'), NULL, NULL, NULL, NULL, 'WARN', 'STATE is a served state'),
   ```
2. Run that MERGE in the SQL Editor (it is the full rule set of the table: a removed line deletes that rule).
3. The next run of the stage notebook checks it. No code change.

## Validation SQL

```sql
-- latest run: one line per table (or simply: SELECT * FROM retail_insights.metadata.dq_logs ORDER BY ended_at DESC)
SELECT object_name, max(run_id) AS run_id,
       count_if(status = 'PASSED') AS passed, count_if(status = 'FAILED' AND severity = 'ERROR') AS errors,
       count_if(status = 'FAILED' AND severity = 'WARN') AS warnings, count_if(status = 'SKIPPED') AS skipped
FROM retail_insights.metadata.dq_results
WHERE run_id = (SELECT max_by(run_id, checked_at) FROM retail_insights.metadata.dq_results)
GROUP BY object_name ORDER BY object_name;

-- what failed, with samples
SELECT object_name, severity, rule_id, failed_count, checked_count, message, failed_sample, source_file
FROM retail_insights.metadata.dq_results
WHERE status = 'FAILED' ORDER BY checked_at DESC, severity, rule_id;

-- reconciliation per file
SELECT object_name, source_file, rule_type, status, expected_value, actual_value
FROM retail_insights.metadata.dq_results
WHERE rule_group = 'RECONCILIATION' ORDER BY checked_at DESC;

-- rules of one table
SELECT rule_id, rule_group, rule_type, column_name, severity, is_active, description
FROM retail_insights.metadata.dq_rules WHERE object_name = 'ORDERS' ORDER BY rule_group, rule_id;
```

## Common errors

| Message | Cause / fix |
|---|---|
| `DQ: 0 active rule(s) for <table>` | the table's MERGE block was not run – run its DDL script's MERGE in the SQL Editor |
| `TABLE_OR_VIEW_NOT_FOUND ... dq_results` | run tables 8–9 of `sql/metadata/01_create_metadata_tables.sql` |
| `header_match: new [X] -> ... ALTER TABLE` | the source sent a new column: add it to the DDL script, run the ALTER, re-run the task (the file is still in `raw/`) |
| `... moved to error/...` | bad file; fix it at the source, put the corrected file back in `raw/<system>/`, re-run |
| `relationships ... orphan row(s)` | a child arrived before its parent; check the parent's file and the job order |
| `check could not run: ...` | the rule itself is wrong (bad column name or SQL); fix the rule's MERGE line |

## Bronze checks

Each bronze table has 9 ERROR rules of its own (`rule_id = bronze.<table>.<check>`, `target_table =
retail_insights.bronze_<system>.<table>`), written by the MERGE at the end of `sql/bronze/bronze_<system>/<table>.sql` and checked by
`tests/validation/bronze_checks.py` with the same `DQRun` (`layer = "BRONZE"`): key filled and unique, `LH_ROW_ID`
unique, `LH_OPERATION_CHANGE` values, flags consistent, `LH_KEY_HASH` = md5 of the key, and stage → bronze reconciliation (row count, latest version, soft
deletes). Rules are loaded per `TARGET_TABLE`, so the stage and bronze rule sets of a table never mix. See
[bronze-layer.md](bronze-layer.md).

Stage also checks the new `IS_DELETED` column (`<table>.accepted_values.IS_DELETED`: `true` or `false`, ERROR).

## Silver and gold checks

Silver tables have 10–13 rules each (`silver.<table>.<check>`, `tests/validation/silver_checks.py`): key filled, one
current row per key, unique `LH_SK`, one row per key and `LH_VERSION`, SCD columns consistent, every reject rule holds for rows that are not deleted,
`bronze_to_silver`, `latest_version` and `quarantine` (WARN). Gold tables have 3–6 (`gold.<table>.<check>`,
`tests/validation/gold_checks.py`): key filled and unique, dimension keys filled, amounts sane,
`no_unknown_members` (WARN) and `row_count_match` against silver. See [silver-layer.md](silver-layer.md) and
[gold-layer.md](gold-layer.md).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
