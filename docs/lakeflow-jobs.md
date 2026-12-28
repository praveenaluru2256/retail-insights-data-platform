# ⏰ Lakeflow Jobs – orchestration

> Five Databricks Lakeflow jobs run the pipeline once a day, one per layer. Each job file in [`jobs/`](../jobs) is
> plain YAML that you paste into the Jobs UI (*Edit as YAML*); the tasks run the notebooks straight from GitHub.

---

## 1. Daily schedule

```mermaid
gantt
    title Daily run (America/Chicago) – schedules are created PAUSED
    dateFormat HH:mm
    axisFormat %H:%M
    section 📥 Landing
    landing_load  (1 task)          :l, 06:00, 15m
    section 🟣 Stage
    stage_load    (10 tasks + sync) :s, 06:30, 40m
    section 🟤 Bronze
    bronze_load   (10 tasks)        :b, 07:30, 40m
    section ⚪ Silver
    silver_load   (10 tasks)        :sv, 08:30, 40m
    section 🟡 Gold
    gold_load     (6 dims + 4 facts):g, 09:30, 40m
```

| Job | File | Reads → writes | Schedule | Watermark |
|---|---|---|---|---|
| `landing_load` | [landing_load.yml](../jobs/landing_load.yml) | generator → S3 `raw/` + volume `raw/` | 06:00 | `metadata.delivery_log` (next day) |
| `stage_load` | [stage_load.yml](../jobs/stage_load.yml) | volume → `stage_<system>.*` | 06:30 | delta column, epoch ms |
| `bronze_load` | [bronze_load.yml](../jobs/bronze_load.yml) | stage → `bronze_<system>.*` | 07:30 | stage `LH_LOADED_DTS` (epoch ms) |
| `silver_load` | [silver_load.yml](../jobs/silver_load.yml) | bronze CDF → `silver_<system>.*` | 08:30 | bronze `_commit_version` |
| `gold_load` | [gold_load.yml](../jobs/gold_load.yml) | silver → `gold.*` | 09:30 | silver `LH_BATCH_ID` |

> Running by hand? Start them in order and wait for each to finish: **landing → stage → bronze → silver → gold**.

---

## 2. Task graphs

### Stage, bronze and silver (same graph, 10 tasks each)

Parents run before children, so relationship checks never see a child before its parent of the same day.

```mermaid
flowchart LR
    SUP["suppliers"] --> PRD["products"]
    STO["stores"] --> ORD["orders"]
    CUS["customers"] --> ORD
    PRO["promotions"] --> ORD
    STO --> INV["inventory"]
    PRD --> INV
    ORD --> OI["order_items"]
    PRD --> OI
    ORD --> PAY["payments"]
    OI --> RET["returns"]
    CUS --> RET

    classDef w1 fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef w2 fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef w3 fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef w4 fill:#FFE8CC,stroke:#F08C00,color:#1b1b1b
    class SUP,STO,CUS,PRO w1
    class PRD,ORD w2
    class INV,OI,PAY w3
    class RET w4
```

🟢 wave 1 (no parents) · 🔵 wave 2 · 🟣 wave 3 · 🟠 wave 4 – never more than 4 tasks at once (Free Edition limit is 5).

`stage_load` has one more task, **`sync_s3_archive`**, after all 10 tables (`run_if: ALL_DONE`, so it also runs when a
table failed): it moves the files the tables archived in the volume from S3 `raw/` to the same `archive/` / `error/`
path in S3, and fails if a loaded file is still stuck in S3 `raw/`.

### Gold (dimensions first, then facts)

```mermaid
flowchart LR
    DD["dim_date"] --> DPR["dim_promotion"]
    DS["dim_supplier"] --> DP["dim_product"]
    DC["dim_customer"]
    DST["dim_store"]
    DC & DP & DST & DPR & DD --> FS["fact_sales"]
    DC & DST & DD --> FP["fact_payments"]
    DC & DP & DST & DD --> FR["fact_returns"]
    DP & DST & DD --> FI["fact_inventory_snapshot"]

    classDef dim fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    classDef fact fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    class DD,DPR,DS,DP,DC,DST dim
    class FS,FP,FR,FI fact
```

---

## 3. Job settings (every job)

| Setting | Value | Why |
|---|---|---|
| `performance_target` | `PERFORMANCE_OPTIMIZED` | Serverless, faster start-up and run time |
| `max_concurrent_runs` | `1` + `queue.enabled: true` | Two runs never move the same watermark at once |
| `timeout_seconds` | `7200` | Stops a stuck run |
| Parameter `run_id` | `{{job.run_id}}` | All tasks of one run share one 5-digit batch (`metadata.batch_log`) |
| Parameter `run_date` (stage) | `{{job.start_time.iso_datetime}}` (UTC) | Turned into the local date (`timezone` in `dev.yaml`, America/Chicago) for the archive folder and `LH_LOAD_DATE` – the UTC date is a day ahead in the evening |
| `schedule.pause_status` | `PAUSED` | Turn on in *Schedules & Triggers* when wanted |
| `git_source` | GitHub, branch `dev` | No user name, workspace path or email in the file; works in any workspace |
| Task retries | `max_retries: 0`, `disable_auto_optimization: true` | Failures are looked at, fixed, then *Repair run* |
| Tags | `project: retail-insights`, `layer: <layer>` | Filter jobs and cost by layer |
| Notifications | added in the UI (*Job notifications*) | Emails are personal, so they are not in Git |

---

## 4. Create, run and recover

```mermaid
flowchart LR
    A["Edit jobs/&lt;job&gt;.yml<br/>in a feature branch"] --> B["PR → dev<br/>merge"]
    B --> C["Jobs & Pipelines → job → ⋮<br/>Edit as YAML → paste → Save"]
    C --> D["Run now / schedule"]
    D --> E{"Task status"}
    E -- "✅ success" --> F["next job"]
    E -- "❌ failed" --> G["metadata.execution_error<br/>dq_results · error_notification"]
    G --> H["fix data / code"] --> I["Repair run<br/>(failed tasks only)"] --> E

    classDef git fill:#F1F3F5,stroke:#212529,color:#1b1b1b
    classDef run fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef ok fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef bad fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    class A,B,C git
    class D,E,I run
    class F ok
    class G,H bad
```

| Situation | What to do |
|---|---|
| `ERROR` data-quality rule failed | Read `metadata.dq_results` / `dq_logs`, fix the data or the rule, **Repair run** |
| Rejected file (`error/`) | Read `metadata.execution_error` (`FILE_VALIDATION`), fix the file, put it back in `raw/<system>/`, rerun |
| Rebuild one table | `UPDATE metadata.object_config SET last_execution_status = 'RELOAD' WHERE object_name = '<table>' AND layer = '<LAYER>'`, then run its job |
| Concurrent-write conflict on metadata | Retried automatically (4 times); after that the task fails with `STATUS_NOT_WRITTEN` – rerun |
| Silver rows rejected | They wait in `metadata.silver_quarantine` and load by themselves once valid (late parents, fixed values) |

---

## 5. Useful monitoring queries

```sql
-- last run per object and layer
SELECT layer, object_name, last_run_id, last_execution_status, updated_at
FROM retail_insights.metadata.object_config ORDER BY layer, object_name;

-- watermarks
SELECT layer, object_id, delta_column, watermark FROM retail_insights.metadata.object_state ORDER BY layer, object_id;

-- data quality of the latest batch
SELECT * FROM retail_insights.metadata.dq_logs ORDER BY batch_id DESC LIMIT 20;

-- open silver quarantine
SELECT object_name, status, count(*) FROM retail_insights.metadata.silver_quarantine GROUP BY ALL;
```

See also: [spark-architecture.md](spark-architecture.md) · [metadata-framework.md](metadata-framework.md) · [data-quality.md](data-quality.md).
