# Branching Strategy

## Branches

| Branch | Purpose | Who writes to it |
|---|---|---|
| `main` | Stable, reviewed code. Represents "production". | Pull requests from `dev` only |
| `dev` | Integration branch. All finished features land here first. | Pull requests from `feature/*` |
| `feature/<phase-or-topic>` | One unit of work (a phase or a focused change). | Direct commits |
| `hotfix/<topic>` | Urgent fix to `main`. Merged back into `dev` too. | Direct commits |

```
main ──────────●────────────────────────────●──────────▶
                \                          / (PR dev → main)
dev              ●───────●────────●───────●──────────▶
                  \     / \      /
feature/...        ●──●    ●───●
                   (PR feature → dev)
```

## Workflow

1. Start from the latest `dev`:
   ```bash
   git checkout dev
   git pull
   git checkout -b feature/phase-2-data-generator
   ```
2. Commit small, focused changes with clear messages.
3. Push the feature branch and open a **pull request into `dev`**.
4. Review → merge into `dev` → delete the feature branch.
5. When a phase is validated end to end, open a **pull request `dev` → `main`**.

## Naming

| Type | Pattern | Example |
|---|---|---|
| Phase work | `feature/phase-<n>-<topic>` | `feature/phase-3-metadata-framework` |
| Focused change | `feature/<topic>` | `feature/scd2-merge-fix` |
| Urgent fix | `hotfix/<topic>` | `hotfix/watermark-null` |

## Commit message format

```
<Phase/area>: <short summary>

- detail 1
- detail 2
```

Example: `Bronze: add CDC merge for incremental loads`

## Rules

- No direct commits to `main` or `dev`.
- No secrets in any branch. If a secret is committed by mistake, rotate it immediately;
  deleting the commit is not enough.
- Databricks Git folders point at a feature branch during development and at `main`
  for scheduled production jobs.
