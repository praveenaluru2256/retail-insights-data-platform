# Architecture Decision Log

Short records of the key design decisions. These feed the final design document.

---

## ADR-001 – Databricks Free Edition with S3 as system of record
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Context.** The brief calls for AWS S3 as the data lake and Unity Catalog external locations.
Databricks Free Edition does not support custom storage locations (no S3 storage credentials /
external locations). A classic AWS workspace would require a VPC, NAT gateway and EC2, which
consume AWS credits.

**Decision.** Keep source files in an S3 bucket as the system of record, and mirror them into a
Unity Catalog Volume (`retail_insights.landing.raw_files`) for ingestion. Only S3 is used on AWS.

**Consequences.**
- Near-zero AWS cost (S3 storage only; no NAT gateway, EC2, Glue).
- Ingestion code reads from a configurable `landing_root`
  (`config/environments/dev.yaml`). Moving to direct S3 on a paid workspace is a config change.
- Storage credentials, external locations and external tables are documented but not provisioned.

---

## ADR-002 – Catalog name `retail_insights`; schemas per medallion layer
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** One catalog, `retail_insights`, with schemas `landing`, `bronze`, `silver`, `gold`,
`control`.

**Why.** Schema-per-layer allows layer-level grants (e.g. BI users read only `gold`), and keeps
framework metadata (`control`) separate from business data.

**Note.** Unity Catalog does not support `ALTER CATALOG ... RENAME`. The initial `retail_dev`
catalog (empty) was replaced by creating `retail_insights` and dropping `retail_dev`.

---

## ADR-003 – OAuth / console access only; no secrets in Git
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** No access keys or tokens are stored in the repository. S3 uploads happen through the
AWS console; Databricks access uses the workspace UI / OAuth. `.env.example` holds placeholders only.

---

## ADR-004 – Private GitHub repository during build
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** `retail-insights-data-platform` is private while under construction and will be made
public as a portfolio project once complete and reviewed.

---

## ADR-006 – S3 bucket configuration
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** One private bucket, `praveen-retail-insights-raw-400399` in `us-east-2`: ACLs disabled,
Block all public access on, versioning on, SSE-S3 encryption, and lifecycle rule
`expire-noncurrent-versions-30d` (noncurrent versions deleted after 30 days, expired delete markers
removed, incomplete multipart uploads aborted after 7 days). Layout: `raw/<source>/<entity>/` and `archive/`.

**Why.** Versioning gives recovery from accidental overwrites; the lifecycle rule caps the cost of
keeping old versions. SSE-S3 provides encryption at rest with no KMS charges.

---

## ADR-005 – main / dev / feature branching
**Date:** 2026-12-21 · **Phase:** 1 · **Status:** Accepted

**Decision.** Use `main` (stable), `dev` (integration) and `feature/*` branches. Work is committed
on feature branches, merged into `dev` by pull request, and promoted to `main` by pull request.
See [`branching-strategy.md`](branching-strategy.md).

**Note.** The foundation was first pushed directly to `main`. It was removed from `main`, which now
holds only an empty `Initial commit`; `dev` and feature branches are built on that commit so pull
requests into `main` share history. Code reaches `main` only by pull request from `dev`.
