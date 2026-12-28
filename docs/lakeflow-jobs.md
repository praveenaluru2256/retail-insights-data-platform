# ⏰ Lakeflow Jobs – orchestration

> Five Databricks Lakeflow jobs run the pipeline **every hour**, one per layer. Each job file in [`jobs/`](../jobs) is
> plain YAML; the tasks run the notebooks straight from GitHub. In production the jobs are deployed by CD: every merge
> into `main` updates them through a Databricks Asset Bundle and points them at branch `main`
> ([ci-cd.md](ci-cd.md)). Pasting a file into the Jobs UI (*Edit as YAML*) is still the way to set them up in a new
> workspace by hand.

---

## 1. Hourly schedule (America/Chicago, schedules ON)

Every hour, 24 times a day. Example hour 10:00 – 11:00 CST:

```mermaid
gantt
    title One hour of runs (America/Chicago) – repeats every hour
    dateFormat HH:mm
    axisFormat %H:%M
    section 📥 Landing
    landing_load  (1 task, ~1 min)            :l, 10:00, 2m
    section 🟣 Stage
    stage_load    (10 tasks + sync, ~9 min)   :s, 10:05, 10m
    section 🟤 Bronze
    bronze_load   (10 tasks, ~4 min)          :b, 10:20, 5m
    section ⚪ Silver
    silver_load   (10 tasks, ~10 min)         :sv, 10:40, 11m
    section 🟡 Gold
    gold_load     (6 dims + 4 facts, ~3 min)  :g, 11:00, 3m
```

| Job | File | Reads → writes | Runs at (CST, every hour) | Cron (Quartz) | Watermark |
|---|---|---|---|---|---|
| `landing_load` | [landing_load.yml](../jobs/landing_load.yml) | generator → S3 `raw/` + volume `raw/` | 10:00, 11:00, 12:00 … (`:00`) | `0 0 * * * ?` | `metadata.delivery_log` (next day) |
| `stage_load` | [stage_load.yml](../jobs/stage_load.yml) | volume → `stage_<system>.*` | 10:05, 11:05, 12:05 … (`:05`) | `0 5 * * * ?` | delta column, epoch ms |
| `bronze_load` | [bronze_load.yml](../jobs/bronze_load.yml) | stage → `bronze_<system>.*` | 10:20, 11:20, 12:20 … (`:20`) | `0 20 * * * ?` | stage `LH_LOADED_DTS` (epoch ms) |
| `silver_load` | [silver_load.yml](../jobs/silver_load.yml) | bronze CDF → `silver_<system>.*` | 10:40, 11:40, 12:40 … (`:40`) | `0 40 * * * ?` | bronze `_commit_version` |
| `gold_load` | [gold_load.yml](../jobs/gold_load.yml) | silver → `gold.*` | 10:00, 11:00, 12:00 … (`:00`) | `0 0 * * * ?` | silver `LH_BATCH_ID` |

How the hour fits together:

- **Gap per step:** landing ~1 min, stage ~9 min (up to ~15 when Free Edition compute is slow), bronze ~4 min,
  silver ~10 min, gold ~3 min, so each job normally ends before the next one starts.
- **Gold at `:00` loads the silver of the hour before** (silver ends ~10:50, gold runs at 11:00), at the same moment
  as the next landing_load. landing (1 task) + gold (at most 4 tasks) stay within the Free Edition limit of 5 job
  tasks at the same time.
- **A late job is not lost:** every job has `max_concurrent_runs: 1` and `queue.enabled: true`, so a run that starts
  while the previous one is still running waits in the queue; each job loads everything above its watermark, so a
  job that starts before the one before it has finished picks the rest up in the next hour.
- **One simulated day per hour:** each landing_load delivers the next generator day (`delivery_log` + 1), so the
  business dates advance 24 days per real day. landing_load refuses to deliver while files of the last delivery
  are still waiting in `raw/`.
- **Timezone:** `timezone_id: America/Chicago` (CST, CDT in summer) – the times stay the same local time all year.
- **Stop the hourly runs:** *Jobs & Pipelines → job → Schedules & Triggers → Pause* (or `pause_status: PAUSED` in the
  file, pasted again). Free Edition has a daily fair-usage limit on serverless compute; pause the schedules when
  the hourly runs are not needed.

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
| `schedule` | hourly cron (above), `timezone_id: America/Chicago`, `pause_status: UNPAUSED` | Pause in *Schedules & Triggers* to stop |
| `git_source` | GitHub, branch `dev` in the file, `main` in production (bundle override) | No user name, workspace path or email in the file; works in any workspace |
| Task retries | `max_retries: 0`, `disable_auto_optimization: true` | Failures are looked at, fixed, then *Repair run* |
| Tags | `project: retail-insights`, `layer: <layer>` | Filter jobs and cost by layer |
| Notifications | On failure + On duration warning, skipped / canceled muted – set by CD from the `NOTIFICATION_EMAIL` secret | Emails are personal, so they are not in Git ([alerts.md](alerts.md), [ci-cd.md](ci-cd.md)) |
| `health` | `RUN_DURATION_SECONDS` > 5 / 15 / 20 / 20 / 30 min (landing / stage / bronze / silver / gold) | Warns when a run overruns the slot before the next layer starts |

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
| Rebuild one table | `UPDATE metadata.object_config SET last_execution_status = 'RELOAD' WHERE object_name = '<TABLE>' AND layer = '<LAYER>'`, then run its job |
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

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
