# ⚡ Spark architecture

> How the pipeline uses **Databricks serverless compute, Spark and Delta Lake**: where code runs, how a notebook
> becomes Spark work, which Delta features each layer relies on, and the performance and concurrency rules
> learned while building it.

---

## 1. Compute model

```mermaid
flowchart LR
    subgraph JOB["⏰ Lakeflow job run"]
        direction TB
        T1["task<br/>notebook A"]
        T2["task<br/>notebook B"]
        T3["task<br/>notebook C"]
    end

    subgraph SRV["☁️ Serverless job compute (performance optimized)"]
        direction TB
        DRV["Python REPL<br/>notebook code · framework · macros"]
        SC["Spark Connect<br/>client"]
        ENG["Spark engine<br/>Photon · adaptive query execution"]
        DRV --> SC --> ENG
    end

    subgraph UC["📚 Unity Catalog"]
        direction TB
        DEL[("Delta tables<br/>stage · bronze · silver · gold · metadata")]
        VOL[("Volume<br/>landing.raw_files")]
    end

    GH["🐙 GitHub<br/>branch dev"] -- "git_source" --> JOB
    T1 & T2 & T3 --> DRV
    ENG <--> DEL
    DRV <-- "os / glob / shutil<br/>(file moves)" --> VOL
    ENG -- "spark.read<br/>csv · json · parquet" --> VOL

    classDef job fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef srv fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef uc fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef gh fill:#F1F3F5,stroke:#212529,color:#1b1b1b
    class T1,T2,T3 job
    class DRV,SC,ENG srv
    class DEL,VOL uc
    class GH gh
```

| Aspect | Choice | Why |
|---|---|---|
| Compute | **Serverless job compute**, `performance_target: PERFORMANCE_OPTIMIZED` | No cluster to manage; faster start-up and run time for small daily batches |
| SQL warehouse | Serverless Starter Warehouse (2X-Small) – DDL by hand, ad-hoc queries, Power BI | A warehouse size does not change job speed: notebook tasks run on job compute |
| Session | Spark Connect (serverless) | Notebook code is a client; DataFrames are plans sent to the engine |
| Code delivery | `git_source` → branch `dev` | The job runs exactly what is merged; no workspace copies |
| Parallelism | Up to 5 tasks at once per account on Free Edition; every job graph keeps ≤ 4 in parallel | Avoid queueing and throttling |
| Retries | `max_retries: 0` + `disable_auto_optimization: true` per task | A blind retry would hide a failed `ERROR` rule or find its file already archived – fix, then *Repair run* |

---

## 2. From notebook to Spark work

Every table notebook is a thin wrapper: settings → one framework call → data quality. The framework builds
DataFrames and SQL; Spark executes them as a few large, set-based operations (no row-by-row Python).

```mermaid
flowchart TB
    N["📓 notebook<br/>settings + SPEC / BUILD_SQL"] --> F["🧩 get_increment_&lt;layer&gt;()<br/>src/retail_insights/macros"]
    F --> R["read<br/>files · Delta table · Change Data Feed"]
    R --> T["transform<br/>DataFrame API + Spark SQL<br/>window · md5 · casts · joins"]
    T --> V["temp view"]
    V --> W["write<br/>append · MERGE INTO"]
    W --> S["metadata<br/>watermark · batch · logs"]
    S --> Q["✅ data quality<br/>tests/ → dq_results"]

    classDef nb fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef fw fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef io fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    class N nb
    class F,T,V fw
    class R,W io
    class S,Q meta
```

| Layer | Read | Main Spark operations | Write |
|---|---|---|---|
| 🟣 Stage | `spark.read.csv/json/parquet` per waiting file | upper-case columns, `unix_millis(delta column) > watermark`, `row_number()` for `LH_ROW_ID` / `LH_SOURCE_ROW_NUM`, `lit()` LH columns | `writeTo(stage).append()` |
| 🟤 Bronze | stage table, `unix_millis(LH_LOADED_DTS) > watermark`, one stage batch at a time | `row_number() over (partition by key order by delta ms desc)`, `md5(concat_ws(...))` key / row hashes | `MERGE INTO` on the business key (insert / update / soft delete) |
| ⚪ Silver | `readChangeFeed` from the last commit + 1 to the latest | `insert` / `update_postimage` only, one row per key per commit, `try_cast` / `try_to_timestamp` parsing, reject rules, parent checks (LEFT JOIN to the parent's silver table) | `MERGE INTO` (SCD1 update or SCD2 close + insert), quarantine `MERGE` |
| 🟡 Gold | `BUILD_SQL` over silver rows with `LH_BATCH_ID > watermark` | joins to dimension versions on `event time >= EFFECTIVE_FROM AND < EFFECTIVE_TO`, unknown member `-1` | `MERGE INTO` on the key with row-hash change detection |

---

## 3. Delta Lake features by layer

```mermaid
flowchart LR
    ST["🟣 Stage<br/>append-only<br/>every version"] -- "batch id" --> BR["🟤 Bronze<br/>MERGE · CLUSTER BY key<br/>Change Data Feed ON"]
    BR -- "_commit_version" --> SV["⚪ Silver<br/>MERGE SCD1/SCD2<br/>Change Data Feed ON"]
    SV -- "batch id" --> GD["🟡 Gold<br/>MERGE · star schema"]
    MD["🟢 metadata<br/>CLUSTER BY (layer, object_id)<br/>deletion vectors → row-level concurrency"]

    classDef stage fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef bronze fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef silver fill:#E9ECEF,stroke:#868E96,color:#1b1b1b
    classDef gold fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef meta fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    class ST stage
    class BR bronze
    class SV silver
    class GD gold
    class MD meta
```

| Feature | Used for |
|---|---|
| **ACID MERGE** | Bronze CDC, silver SCD1 / SCD2, gold incremental loads, quarantine |
| **Change Data Feed** (`delta.enableChangeDataFeed = true`) | Bronze and silver: the next layer reads only the rows a commit changed |
| **Liquid clustering** (`CLUSTER BY`) | Bronze on the business key (fast MERGE); metadata on `(layer, object_id)` |
| **Deletion vectors + row-level concurrency** | Parallel tasks update different rows of `object_config` / `object_state` in the same second without conflicts |
| **Time travel / `DESCRIBE HISTORY`** | Silver finds the latest bronze version; snapshot fallback when the feed cannot be read |
| **Informational PK / FK constraints** | Documents keys in Unity Catalog; the framework and DQ rules enforce them |

---

## 4. Performance and reliability rules

| Rule | Reason |
|---|---|
| **No `DataFrame.cache()` / `persist()`** on serverless | On serverless a cache is materialised in a session volume; gold hit the Unity Catalog volume quota (50) – see PR #23 |
| Set-based SQL, never Python loops over rows | One MERGE per batch / commit instead of per row |
| Small files are fine at this scale | Daily files are KB-sized; clustering keeps MERGE targets tidy |
| Watermark moves **after** the write commits | A failure re-reads the same input next run; MERGE + hashes make it idempotent |
| Concurrent-write retry (`framework/retry.py`) | Metadata status updates retry a Delta conflict up to 4 times with backoff, else log `STATUS_NOT_WRITTEN` and fail |
| Parents before children in every job | Relationship DQ rules and silver parent checks never see a child before its parent |
| `max_concurrent_runs: 1` + queueing | Two runs of the same job never race on one watermark |

---

## 5. Where Python runs vs where Spark runs

| Runs in Python (driver) | Runs in Spark (engine) |
|---|---|
| Find waiting files (`glob`), header checks, move files to `archive/` / `error/` | Read and parse files |
| S3 calls (boto3) in `put_delivery_s3` | Filter by watermark, hashes, windows, joins |
| Build SQL text from `SPEC` / `BUILD_SQL` | MERGE / append into Delta |
| Read / write single metadata values | Data-quality aggregations (counts, uniqueness, relationships) |

See also: [architecture.md](architecture.md) · [lakeflow-jobs.md](lakeflow-jobs.md) · [metadata-framework.md](metadata-framework.md).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
