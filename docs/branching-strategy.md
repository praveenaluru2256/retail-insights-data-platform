# 🐙 GitHub & branching strategy

> How code moves from a laptop to the scheduled jobs: branches, pull requests, the Databricks Git folder and the
> rules that keep secrets out of Git.

---

## 1. Branches

| Branch | Purpose | Who writes to it |
|---|---|---|
| `main` | Stable, reviewed code – "production" | Pull requests from `dev` only |
| `dev` | Integration branch; **the jobs run from here** (`git_source`) | Pull requests from `feature/*` |
| `feature/<topic>` | One unit of work (a phase or a focused change) | Direct commits |
| `hotfix/<topic>` | Urgent fix; merged back into `dev` too | Direct commits |

```mermaid
gitGraph
    commit id: "repo setup"
    branch dev
    checkout dev
    commit id: "phase 1-3"
    branch feature/bronze-layer
    checkout feature/bronze-layer
    commit id: "bronze MERGE"
    commit id: "bronze DQ"
    checkout dev
    merge feature/bronze-layer id: "PR #20"
    branch feature/silver-gold
    checkout feature/silver-gold
    commit id: "silver CDF"
    commit id: "gold star"
    checkout dev
    merge feature/silver-gold id: "PR #21"
    branch feature/powerbi-report
    checkout feature/powerbi-report
    commit id: "8 pages"
    checkout dev
    merge feature/powerbi-report id: "PR #24"
    checkout main
    merge dev id: "release" type: HIGHLIGHT
```

---

## 2. Workflow

```mermaid
flowchart LR
    A["git checkout dev<br/>git pull"] --> B["git checkout -b<br/>feature/&lt;topic&gt;"]
    B --> C["commit small,<br/>focused changes"]
    C --> D["push + open PR<br/>→ dev"]
    D --> E{"review"}
    E -- "changes" --> C
    E -- "approved" --> F["merge → dev<br/>delete branch"]
    F --> G["Databricks Git folder<br/>Pull · jobs use dev"]
    G --> H["phase validated<br/>PR dev → main"]

    classDef git fill:#F1F3F5,stroke:#212529,color:#1b1b1b
    classDef pr fill:#E5DBFF,stroke:#7048E8,color:#1b1b1b
    classDef ok fill:#D3F9D8,stroke:#2F9E44,color:#1b1b1b
    classDef dbx fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    class A,B,C git
    class D,E pr
    class F,H ok
    class G dbx
```

1. Start from the latest `dev`: `git checkout dev && git pull && git checkout -b feature/<topic>`.
2. Commit small, focused changes with clear messages.
3. Push and open a **pull request into `dev`**; describe what changed and how it was tested.
4. CI (`.github/workflows/ci.yml`) must be green, then review → merge → delete the feature branch.
5. In Databricks, **Pull** in the Git folder; the jobs pick up `dev` on their next run.
6. When a phase is validated end to end, open a **pull request `dev` → `main`**; merging it deploys the jobs (CD, [ci-cd.md](ci-cd.md)).

---

## 3. Naming

| Type | Pattern | Examples from this repo |
|---|---|---|
| Phase work | `feature/phase-<n>-<topic>` or `feature/<layer>` | `feature/phase-3-metadata-framework`, `feature/bronze-layer` |
| Focused change | `feature/<topic>` | `feature/no-dataframe-cache`, `feature/metadata-concurrency`, `feature/powerbi-report` |
| Urgent fix | `hotfix/<topic>` | none needed so far |

### Commit message format

```
<Layer/area>: <short summary>

- detail 1
- detail 2
```

Example: `Bronze: add CDC merge for incremental loads`

---

## 4. GitHub ⇄ Databricks

```mermaid
flowchart LR
    LAP["💻 VS Code<br/>local clone"] -- "push feature/*" --> GH["🐙 GitHub<br/>praveenaluru2256/<br/>retail-insights-data-platform"]
    GH -- "PR merged → dev" --> GH
    GH -- "Git folder (linked account)<br/>open / run notebooks by hand" --> GF["🧱 Workspace<br/>Git folder"]
    GH -- "git_source: branch dev<br/>(each job run)" --> JOBS["⏰ Lakeflow Jobs<br/>5 jobs"]
    GH -- "powerbi/*.pbix" --> PBI["📊 Power BI Desktop"]

    classDef gh fill:#F1F3F5,stroke:#212529,color:#1b1b1b
    classDef dbx fill:#FFD8A8,stroke:#D9480F,color:#1b1b1b
    classDef bi fill:#FFDEEB,stroke:#D6336C,color:#1b1b1b
    classDef lap fill:#D0EBFF,stroke:#1C7ED6,color:#1b1b1b
    class GH gh
    class GF,JOBS dbx
    class PBI bi
    class LAP lap
```

| Link | Set up once | Used for |
|---|---|---|
| Linked account | Settings → Linked accounts → GitHub (the repository is private) | Git folder and `git_source` access |
| Git folder | Workspace → Create → Git folder → repository URL | Run and debug notebooks by hand on a feature branch |
| `git_source` in every job file | `git_url`, `git_provider: gitHub`, `git_branch: dev` | Scheduled runs use exactly the merged code |

---

## 5. What goes in Git – and what never does

| ✅ In Git | 🚫 Never in Git |
|---|---|
| Notebooks, framework code, tests | AWS keys, Databricks tokens, passwords |
| DDL scripts (`sql/`), job YAML (`jobs/`) | `.databrickscfg`, `.env` (only `.env.example` with placeholders) |
| Config without secrets (`config/environments/dev.yaml`) | Personal emails for job notifications |
| Docs, Power BI `.pbix` (no credentials inside) | Downloaded data extracts |

If a secret is committed by mistake, **rotate it immediately** – deleting the commit is not enough.

---

## 6. Rules

- No direct commits to `main` or `dev`; every change is a pull request.
- The repository owner reviews and merges pull requests; delete the feature branch after merge (older ones can be pruned).
- `main` stays empty until a phase is validated end to end, then receives `dev` through one PR.
- Databricks Git folders point at a feature branch during development; jobs always run `dev`.

---

<sub>© 2026 Praveen Aluru · Retail Insights Data Platform · All rights reserved · view only, see [LICENSE](../LICENSE)</sub>
