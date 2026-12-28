# 🧭 How to explore this project

I put this page together for anyone looking through the repository for the first time – a recruiter, a hiring
manager or another engineer. It tells you where to click and what you will see, in the order I would show it if we
were sitting together. Nothing here needs to be installed.

---

## Part 1 – On GitHub (5 minutes)

### Step 1 · Start with the front page
1. Open the repository: **github.com/praveenaluru2256/retail-insights-data-platform**.
2. Scroll down below the file list. GitHub shows the **README** there.
3. Look at the screenshot at the top – it is the *Executive Summary* page of the Power BI report.
4. Keep scrolling to **By the numbers** and **Architecture**. The coloured diagram is the whole platform on one line:
   source files → S3 → stage → bronze → silver → gold → Power BI.

### Step 2 · See every report page
1. In the README, scroll to **📊 Power BI**.
2. Click **🖼️ All 13 pages** to open the gallery.
3. Click any picture to open it full size. The first nine pages are for the business; the last four
   (*Pipeline Health*, *Data Quality Scorecard*, *Watermarks & Freshness*, *Errors & Quarantine*) are how I watch
   the pipeline itself.

### Step 3 · Read the design
1. Click the **docs** folder in the file list.
2. Click **README.md** inside it. This is the table of contents for the design documents.
3. Suggested order:
   - **architecture.md** – the big picture, schemas and naming
   - **stage-layer.md → bronze-layer.md → silver-layer.md → gold-layer.md** – one layer at a time
   - **lakeflow-jobs.md** – how the five hourly jobs run
   - **alerts.md** – the emails I get when something fails, with the SQL to check it
   - **decisions.md** – why I chose each approach (45 short decision records)
4. The diagrams render directly on GitHub; you do not need any tool to view them.

### Step 4 · Look at the code
| To see… | Click |
|---|---|
| The reusable loading logic for each layer | **src → retail_insights → macros** → `stage.py`, `bronze.py`, `silver.py`, `gold.py` |
| How one table is loaded | **notebooks → silver → silver_salesforce → customers.py** (its `SPEC` holds the table's business rules) |
| The table definitions | **sql → silver → silver_salesforce → customers.sql** (table DDL plus its data-quality rules) |
| The data-quality checks | **tests → validation** and **tests → schema** |
| The hourly schedule | **jobs → stage_load.yml** (the comments at the top explain every setting) |
| The source data generator | **data_generator → README.md** |

Tip: press the **`.`** key while viewing the repository to open the GitHub web editor with a file tree on the left
(read-only browsing, nothing is changed).

---

## Part 2 – In Power BI Desktop (if you received the report from me)

1. Open **Power BI Desktop** (Windows).
2. Click **File → Open report → Browse reports** and choose **retail-insights.pbix**.
3. The report opens on **Executive Summary**.
4. Move between pages with the **tabs at the bottom**, or **hold Ctrl and click** a button in the navy navigation bar
   at the top (in the Power BI service a normal click is enough).
5. Use the **Year / Month / Region / Channel** drop-downs under the title. They are synced, so a filter you set on one
   business page follows you to the others.
6. Hover over any bar, line or slice to see its exact value.
7. On the *Pipeline Ops* pages, green means succeeded or passed, red failed, grey skipped and amber or orange a
   warning.

The report reads from my Databricks workspace, so **Refresh** only works with access to it; the data saved in the
file is enough to explore every page.

---

## Part 3 – In Databricks (to run it end to end)

This is the short version; every detail is in [setup-guide.md](setup-guide.md).

1. Sign in to Databricks and click **SQL Editor** in the left menu.
2. Click **+** → **Query**, paste a script from the `sql/` folder and click **Run all** (run order is in the setup
   guide, Step 1).
3. Click **Workspace** → **Create** → **Git folder**, paste the repository URL and click **Create Git folder**.
4. Click **Jobs & Pipelines** → **Create** → **Job**, then **⋮** (top right) → **Edit as YAML**, paste a file from
   `jobs/` and click **Save**. Repeat for the five jobs.
5. Open **landing_load** and click **Run now**. Then run **stage_load**, **bronze_load**, **silver_load** and
   **gold_load** in that order – or let the hourly schedules do it.
6. Click **Runs** in the left menu to watch the tasks. Click a run, then a task, to see its output.
7. In the SQL Editor, check the results:

```sql
SELECT LAYER, OBJECT_NAME, STATUS, ROWS_INSERTED
FROM retail_insights.metadata.execution_log
ORDER BY START_TS DESC
LIMIT 20;
```

---

## Questions

If something is unclear or you would like a walkthrough, reach me through my GitHub profile:
**github.com/praveenaluru2256**.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
