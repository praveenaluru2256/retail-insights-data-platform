# 📧 Email alerts and how to check them

> Two kinds of email tell you when the hourly pipeline needs a look. Every alert email carries the SQL to
> run, so you can go straight from the email to the cause.

---

## 1. What sends email

```mermaid
flowchart LR
    subgraph J["Lakeflow jobs (built-in)"]
        direction TB
        F["❌ On failure<br/>a task failed"]
        D["⏱️ On duration warning<br/>run longer than its slot"]
    end
    subgraph M["metadata tables"]
        direction TB
        EL["execution_log"]
        EE["execution_error"]
        DR["dq_results"]
        SQ["silver_quarantine"]
    end
    V["v_pipeline_issues<br/>one row per problem<br/>+ CHECK_QUERY"]
    subgraph A["Databricks SQL alerts (every hour :58)"]
        direction TB
        AE["🔴 Pipeline Errors (last hour)<br/>ERROR · CRITICAL"]
        AW["🟠 Pipeline Warnings (last hour)<br/>WARN · WARNING"]
    end
    MAIL["📧 your inbox"]
    EL & EE & DR & SQ --> V --> AE & AW --> MAIL
    F & D --> MAIL

    classDef job fill:#FFE3E3,stroke:#E03131,color:#1b1b1b
    classDef meta fill:#E7F5FF,stroke:#1C7ED6,color:#1b1b1b
    classDef view fill:#FFF4E6,stroke:#F08C00,color:#1b1b1b
    classDef alert fill:#1F3A68,stroke:#1F3A68,color:#ffffff
    class F,D job
    class EL,EE,DR,SQ meta
    class V view
    class AE,AW alert
```

| Email | Sent by | When | Subject starts with |
|---|---|---|---|
| Job failed | Job notifications (each of the 5 jobs) | a task fails (crash, ERROR data-quality rule, rejected file) | `[Databricks] Run failed …` |
| Job running too long | Job notifications + `health` rule in `jobs/*.yml` | a run is still going after its slot (below) | `[Databricks] … duration warning` |
| Pipeline Errors (last hour) | SQL alert on `metadata.v_pipeline_issues` | hourly at :58 if ERROR / CRITICAL problems were recorded in the last 60 min | `[Retail Insights] Pipeline Errors (last hour): N problem(s) to check` |
| Pipeline Warnings (last hour) | SQL alert on `metadata.v_pipeline_issues` | hourly at :58 if WARN / WARNING problems were recorded in the last 60 min | `[Retail Insights] Pipeline Warnings (last hour): N warning(s) to check` |

Skipped and canceled job runs send no email (muted). An hour with no problems sends nothing.

### Duration warnings (the slot each job has before the next layer starts)

| Job | Starts | Warning after | Why |
|---|---|---|---|
| landing_load | :00 | 5 min | stage starts at :05 |
| stage_load | :05 | 15 min | bronze starts at :20 |
| bronze_load | :20 | 20 min | silver starts at :40 |
| silver_load | :40 | 20 min | gold starts at :00 |
| gold_load | :00 | 30 min | half the hour |

The 2-hour job timeout still stops a run that hangs.

---

## 2. What the alert emails show

Each row of the email table is one problem from `retail_insights.metadata.v_pipeline_issues`
([sql/metadata/03_create_alert_views.sql](../sql/metadata/03_create_alert_views.sql)):

| Column | Meaning |
|---|---|
| `ISSUE_TYPE` | `RUN_FAILED`, `ERROR_RUNTIME`, `ERROR_FILE_VALIDATION`, `DQ_ERROR`, `DQ_WARN`, `QUARANTINE_EXHAUSTED` |
| `SEVERITY` | `CRITICAL`, `ERROR`, `WARN`, `WARNING` |
| `LAYER` / `OBJECT_NAME` | where it happened, e.g. `SILVER` / `ORDER_ITEMS` |
| `DETECTED_CST` | when, in CST |
| `RUN_ID` | the Databricks job run id |
| `DETAIL` | what went wrong in one line (rule + message + failed count, error code + message, key + reasons) |
| **`CHECK_QUERY`** | **the SQL to paste into the SQL Editor to look at this problem** |

| Issue type | Source table | CHECK_QUERY returns |
|---|---|---|
| `RUN_FAILED` | `execution_log` | the failed load row (then open the job run for the task output) |
| `ERROR_RUNTIME` / `ERROR_FILE_VALIDATION` | `execution_error` | the full error: code, message, file, payload |
| `DQ_ERROR` / `DQ_WARN` | `dq_results` + `dq_rules` | the rule (type, column, expression), expected vs actual value, up to 5 failing values, file |
| `QUARANTINE_EXHAUSTED` | `silver_quarantine` | the rejected record (JSON), its key, reasons and attempts (reported once, on the 3rd failed try) |

---

## 3. How to check a problem from the email (step by step)

1. Open the email and find the row you want to check.
2. Copy the value in the **CHECK_QUERY** column.
3. In Databricks open **SQL Editor** → **+** (new query), paste it, click **Run all**.
4. Read the result:
   - **DQ rows:** compare `EXPECTED_VALUE` with `ACTUAL_VALUE`; `FAILED_SAMPLE` lists failing keys/values; `EXPRESSION` is the rule.
   - **Errors:** `ERROR_CODE` + `ERROR_MESSAGE` say what failed; `SOURCE_FILE` is the file involved.
   - **Quarantine:** `REASONS` says why the record was rejected (missing parent, bad value); `RECORD` is the data.
5. For `RUN_FAILED` / `ERROR_RUNTIME`: **Jobs & Pipelines → the job → Runs →** the run with that `RUN_ID` → the red
   task → **Output** shows the stack trace.
6. Fix the cause, then **Repair run** the failed task (see [lakeflow-jobs.md](lakeflow-jobs.md)).

### Handy checks (paste into the SQL Editor)

```sql
-- 1. Every problem of the last 24 hours, newest first
SELECT ISSUE_TYPE, SEVERITY, LAYER, OBJECT_NAME,
       from_utc_timestamp(DETECTED_AT, 'America/Chicago') AS DETECTED_CST, DETAIL, CHECK_QUERY
FROM retail_insights.metadata.v_pipeline_issues
WHERE DETECTED_AT > current_timestamp() - INTERVAL 24 HOURS
ORDER BY DETECTED_AT DESC;

-- 2. Problems per day and type (is it getting better?)
SELECT to_date(from_utc_timestamp(DETECTED_AT, 'America/Chicago')) AS DAY_CST, ISSUE_TYPE, count(*) AS PROBLEMS
FROM retail_insights.metadata.v_pipeline_issues
GROUP BY ALL ORDER BY DAY_CST DESC, PROBLEMS DESC;

-- 3. Last run of every object per layer (did everything load this hour?)
SELECT LAYER, OBJECT_NAME, STATUS, from_utc_timestamp(START_TS, 'America/Chicago') AS START_CST,
       ROWS_INSERTED, ROWS_UPDATED
FROM retail_insights.metadata.execution_log
QUALIFY row_number() OVER (PARTITION BY LAYER, OBJECT_NAME ORDER BY START_TS DESC) = 1
ORDER BY LAYER, OBJECT_NAME;

-- 4. Watermarks and freshness
SELECT LAYER, OBJECT_NAME, WATERMARK, CONSECUTIVE_FAILURES,
       from_utc_timestamp(LAST_SUCCESS_AT, 'America/Chicago') AS LAST_SUCCESS_CST
FROM retail_insights.metadata.object_state
ORDER BY CONSECUTIVE_FAILURES DESC, LAST_SUCCESS_AT;

-- 5. Records still waiting in silver quarantine
SELECT OBJECT_NAME, STATUS, count(*) AS RECORDS, max(ATTEMPTS) AS MAX_ATTEMPTS
FROM retail_insights.metadata.silver_quarantine
WHERE STATUS <> 'RESOLVED'
GROUP BY ALL ORDER BY RECORDS DESC;
```

The Power BI **Pipeline Ops** pages show the same data as charts ([power-bi-reports.md](power-bi-reports.md#6-pipeline-ops-pages-metadata-tracking)).

---

## 4. Set it up in another workspace (step by step)

Email addresses are personal, so they are not in the repository; add your own in the UI.

1. **View:** SQL Editor → open `sql/metadata/03_create_alert_views.sql` → **Run all**.
2. **Job emails** (repeat for the 5 jobs): Jobs & Pipelines → the job → **Job notifications → Add notifications** →
   Destination **Email address** (yours) → tick **Failure** and **Duration warning** → tick **Mute notifications
   for skipped runs** and **… canceled runs** → **Save**. The duration warning itself comes from the `health` rule
   in `jobs/<job>.yml` (or **Job health → Add metric thresholds → Run duration → Warning threshold**).
3. **Alerts** (one each for `sql/alerts/01_pipeline_errors_alert.sql` and `02_pipeline_warnings_alert.sql`):
   1. **Alerts → Create alert**, paste the query from `SELECT …` on, click **Run**.
   2. **Condition:** `Count` · `ISSUE_TYPE` · `>` · `0`.
   3. **Schedule:** tick *Show cron syntax*, `0 58 * * * ?`, time zone `America/Chicago`.
   4. **Notifications:** add your email.
   5. **Advanced:** Notification frequency **Always**; Empty result state **OK**; **Use custom template** with the
      subject and body below.
   6. Name it `Pipeline Errors (last hour)` / `Pipeline Warnings (last hour)` → **Create**.

**Subject**

```text
[Retail Insights] {{ALERT_NAME}}: {{QUERY_RESULT_VALUE}} problem(s) to check
```

**Body** (HTML; the warnings alert uses the same with "warning(s)")

```html
<h3>{{ALERT_NAME}} ({{ALERT_STATUS}})</h3>
<p><b>{{QUERY_RESULT_VALUE}}</b> pipeline problem(s) with severity ERROR or CRITICAL were recorded in the last hour.</p>
<p><b>How to check:</b> copy the <b>CHECK_QUERY</b> of a row into the Databricks SQL Editor and run it. For RUN_FAILED
and ERROR_RUNTIME rows also open the job run (RUN_ID) in Jobs &amp; Pipelines &gt; Runs to see the task output.</p>
{{QUERY_RESULT_TABLE}}
<p>All recorded problems: <code>SELECT * FROM retail_insights.metadata.v_pipeline_issues ORDER BY DETECTED_AT DESC;</code></p>
<p><a href="{{ALERT_URL}}">Open this alert in Databricks</a></p>
```

### Why these settings

| Setting | Why |
|---|---|
| 60-minute window, hourly at :58 | Windows do not overlap, so every problem is emailed exactly once; :58 is after silver (:40) and gold (:00) finish |
| Frequency **Always** | A new problem every hour is emailed every hour (with **Once**, a second hour of problems would stay silent) |
| Empty result **OK** | No rows = nothing wrong, no email |
| Errors and warnings apart | Different urgency; a mail filter can route them differently |
| Exhausted quarantine reported once (`ATTEMPTS = 3`) | Exhausted rows are retried every run; reporting each retry would repeat the same email every hour |

---

## 5. Turn emails off

- **Pausing the jobs:** pause the two alerts too (alert → **Schedule** → pause), or they keep evaluating (no
  email, since nothing new is recorded).
- **One job:** job → Job notifications → remove the address.
- **Just warnings:** pause *Pipeline Warnings (last hour)*.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
