# 🚦 CI / CD – checks and deployment

> Every change is checked automatically before it can be merged (CI), and every merge into `main` deploys the five
> Lakeflow jobs to Databricks with a Databricks Asset Bundle (CD). Code reaches the jobs through Git; job settings
> reach Databricks through the bundle; table DDL stays a manual, reviewed step.

---

## ✅ Status – live since 28 Dec 2026

| Item | State |
|---|---|
| CI | Green on every pull request into `dev` and `main` (ruff, compile, 25 unit tests) |
| CD | First production deploy on 28 Dec 2026 (manual run with `bind_existing_jobs`), green in about 2.5 minutes |
| Jobs bound to the bundle | `landing_load`, `stage_load`, `bronze_load`, `silver_load`, `gold_load` – same job ids, schedules and run history |
| Branch the jobs run from | `main` (checked by the last CD step on every deploy) |
| Alert email | Set by CD from the `NOTIFICATION_EMAIL` secret on all five jobs |
| GitHub secrets | `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `NOTIFICATION_EMAIL` |
| GitHub variables | `JOB_ID_LANDING`, `JOB_ID_STAGE`, `JOB_ID_BRONZE`, `JOB_ID_SILVER`, `JOB_ID_GOLD` |

From now on a merge from `dev` into `main` is the only way job settings change in production.

---

## 1. The flow

```mermaid
flowchart LR
    A["feature/* branch"] -->|pull request| B{"CI<br/>lint · compile · unit tests<br/>job files · secrets scan"}
    B -->|green + review| C["dev<br/>integration"]
    C -->|pull request| D{"CI again"}
    D -->|green + review| E["main<br/>production"]
    E -->|push| F["CD<br/>checks → bundle validate<br/>→ approval → deploy"]
    F --> G["5 Lakeflow jobs<br/>git_branch main<br/>same job ids"]
    G -->|hourly| H["landing → stage → bronze → silver → gold"]
    classDef ci fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    classDef br fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef cd fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef run fill:#FFEC99,stroke:#E67700,color:#1b1b1b
    class B,D ci
    class A,C,E br
    class F,G cd
    class H run
```

| Stage | Trigger | File | What it does |
|---|---|---|---|
| CI | pull request into `dev` or `main`, push to `dev`, manual | `.github/workflows/ci.yml` | lint, compile, unit tests, job-file checks, credential scan |
| CD | push (merge) into `main`, manual | `.github/workflows/cd.yml` | runs CI, validates the bundle, waits for approval (optional), deploys the jobs, verifies them |
| Bundle | used by CD (or by hand) | `databricks.yml` + `jobs/*.yml` | defines the five jobs for target `prod` (branch `main`, alert email from a secret) |

---

## 2. CI – what is checked

| Step | Tool | Fails when |
|---|---|---|
| Lint | `ruff check src tests data_generator` (`ruff.toml`) | syntax errors, undefined names, unused imports, common bugs |
| Compile | `python -m compileall` (notebooks included) | any Python file does not compile |
| Framework rules | `tests/unit/test_framework.py` | 5-digit batch ids, run identity (task key, manual runs) or the processing date (UTC → America/Chicago) break |
| Bronze versions | `tests/unit/test_bronze_versions.py` (local Spark) | latest-version-per-key, hashes, soft-delete flags or the file-by-file order of a RELOAD batch (ADR-046) break |
| Job definitions | `tests/unit/test_job_definitions.py` | a job is missing, a notebook path does not exist, a dependency points to an unknown task, retries are not 0, the schedule is not America/Chicago, an email is written in a job file, or the bundle does not cover all five jobs from `main` |
| Repo hygiene | `tests/unit/test_repo_hygiene.py` | an AWS key, Databricks or GitHub token or private key is committed, or a source file lacks the copyright notice |

The test report is kept as a build artifact for 14 days. Run the same checks locally:

```bash
pip install -r requirements-dev.txt ruff pytest pyspark==3.5.3
ruff check src tests data_generator
python -m compileall -q src tests data_generator notebooks
pytest tests/unit -q
```

---

## 3. CD – how a deployment works

1. A pull request from `dev` into `main` is merged.
2. CD starts and runs the CI checks again on `main`.
3. `databricks bundle validate -t prod` checks the bundle against the workspace.
4. The job waits for approval when the GitHub environment `production` has a required reviewer.
5. `databricks bundle deploy -t prod` updates the five jobs in place: same job ids, schedules and run history, with
   `git_branch: main` and the alert email from the secret.
6. A final step reads `databricks bundle summary` and fails unless all five jobs run from `main`.
7. The next scheduled run uses the merged code (the jobs read notebooks straight from GitHub).

What CD does **not** do, on purpose:

| Not deployed | Why | How it is done |
|---|---|---|
| Table DDL (`sql/`) | DDL is reviewed and run by hand (no DDL from code) | SQL Editor, run the changed script once, before merging into `main` |
| SQL alerts | personal email, workspace object | set up once (alerts.md) |
| Secrets (AWS key) | never in Git or CI | Databricks secret scope `aws` |

---

## 4. One-time setup (step by step – done 28 Dec 2026)

1. **Databricks token** – in Databricks: avatar → *Settings* → *Developer* → *Access tokens* → *Generate new token*
   (comment `github-cd`, lifetime 90 days). Copy it once; it is never written to the repository.
2. **GitHub secrets** – repository → *Settings* → *Secrets and variables* → *Actions* → *New repository secret*:
   `DATABRICKS_HOST` (the workspace URL), `DATABRICKS_TOKEN` (step 1), `NOTIFICATION_EMAIL` (alert address).
3. **Job ids** – same page → *Variables* tab → add `JOB_ID_LANDING`, `JOB_ID_STAGE`, `JOB_ID_BRONZE`,
   `JOB_ID_SILVER`, `JOB_ID_GOLD` (each job's id from *Jobs & Pipelines → job → Job details*).
4. **Approval gate (recommended)** – *Settings* → *Environments* → *New environment* `production` → tick
   *Required reviewers* → add yourself.
5. **Branch protection** – *Settings* → *Branches* → *Add rule* for `main` and for `dev`: *Require a pull request*,
   *Require status checks to pass* → select `checks`.
6. **First deploy** – *Actions* → *CD* → *Run workflow* → branch `main` → tick **bind_existing_jobs** → *Run*. This
   adopts the existing five jobs (by id) into the bundle and deploys them from `main`.
7. **Check** – open each job in *Jobs & Pipelines*: *Git* shows branch `main`, *Job notifications* shows your email.
   From now on every merge into `main` deploys automatically.

---

## 5. Day-to-day rules

1. **Change jobs in Git, not in the UI.** Edit `jobs/<layer>_load.yml` on a feature branch and merge it through `dev`
   into `main`. A change made by hand in the Jobs UI is overwritten by the next deploy.
2. **Pausing is the one UI change that is fine for a short time** (*Schedules & Triggers → Pause*), but the next
   deploy turns the schedule back on. To pause for longer, set `pause_status: PAUSED` in the job file and merge it.
3. **DDL first, merge second.** If a change needs a new column or table, run the reviewed DDL in the SQL Editor
   before the pull request into `main` is merged, so the first run after the deploy finds the table ready.
4. **Do not tick `bind_existing_jobs` again.** Binding is needed once per workspace; later runs just deploy.
5. **Watch the CD run** after each merge: *Actions → CD*. A red run deploys nothing; the jobs keep the last good
   version.

---

## 6. Rotating the Databricks token (every 90 days)

1. In Databricks: avatar → *Settings* → *Developer* → *Access tokens* → *Generate new token* (comment `github-cd`,
   90 days). Copy it.
2. In GitHub: *Settings* → *Secrets and variables* → *Actions* → `DATABRICKS_TOKEN` → pencil icon → paste → *Update
   secret*.
3. *Actions* → *CD* → *Run workflow* on `main` (leave `bind_existing_jobs` unticked) and check that it is green.
4. Back in Databricks, revoke the old token.

---

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| CD fails at *Check the secrets are set* | A secret is missing or misspelled | Add it under *Settings → Secrets and variables → Actions* (names in section 4) |
| CD fails at *Validate the bundle* with 401 / 403 | Token expired or revoked | Rotate it (section 6) |
| CD creates new jobs instead of updating the old ones | The jobs were never bound in this workspace | Delete the new copies, then run CD once with `bind_existing_jobs` |
| *Verify the deployed jobs run from main* fails | A job file was added or renamed without the bundle override | Add the job to the `prod` target in `databricks.yml` |
| Warning: bundle root is writable by all workspace users | The bundle lives under `/Workspace/Shared` | Harmless in a one-person workspace; move `root_path` under the user folder or add `permissions` for a shared one |
| Warning: Node.js 20 / `setup-java@v4` deprecated | GitHub runner notice | Still works; bump the action versions in a small pull request |

---

## 8. Rollback

1. Revert the faulty merge on `main` (GitHub → the pull request → *Revert* → merge the revert pull request).
2. CD redeploys the previous job definitions; the next run uses the previous code.
3. If a table changed, run the previous version of its DDL script by hand, and set the object to `RELOAD` only if
   its data must be rebuilt (stage-layer.md, "Last execution status and RELOAD").

---

## 9. Security of the pipeline

| Item | Rule |
|---|---|
| Databricks token | GitHub secret only; masked in logs; rotate every 90 days |
| Alert email | GitHub secret, passed as bundle variable `notification_email` – never in a committed file (CI checks it) |
| Workflow permissions | `contents: read` only; no write access to the repository |
| Deploy target | `prod` in `mode: production`; bundle files under `/Workspace/Shared/.bundle/…` |
| Approvals | optional required reviewer on the `production` environment |

See also: [branching-strategy.md](branching-strategy.md) · [lakeflow-jobs.md](lakeflow-jobs.md) · [decisions.md](decisions.md) (ADR-047).

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
