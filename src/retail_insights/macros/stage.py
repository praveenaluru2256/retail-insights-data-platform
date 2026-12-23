"""Stage macros - the reusable functions every Stage model calls (like dbt macros).

A Stage *model* is one small notebook per table (notebooks/stage/models/<schema>/<table>.py) plus one DDL file
(sql/stage/<schema>/<table>.sql). The model only names its table; everything else happens here, with DataFrames:

    get_increment_stage(spark, "customers")
        1. create_stage_table      run sql/stage/stage_salesforce/customers.sql (CREATE TABLE IF NOT EXISTS)
        2. check_landing_files     raw/salesforce/customers.csv: name, format, not empty -> bad files to error/
        3. load_object_to_stage    read file -> DataFrame -> LH columns -> WHERE epoch(LASTMODIFIEDDATE) > watermark
                                   -> append under the run's 5-digit batch -> execution_log + object_state
        4. archive                 loaded files raw/ -> archive/<system>/YYYY/MM/DD/

Input is the landing volume only: notebooks/landing/put_delivery_s3 writes every delivery to S3 *and* the volume,
and keeps S3 archive/ and error/ in step. Nothing in Stage talks to S3.

Run once per pipeline run (not per model): prepare_stage_metadata() and reject_unrecognised_files() - the runner
notebook notebooks/stage/run_stage.py calls them, a model run on its own calls prepare_stage_metadata() itself.
"""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import TYPE_CHECKING

from ..framework.batch import LazyBatch, ensure_batch_log
from ..framework.config import FrameworkConfig, ObjectConfig, load_object_configs
from ..framework.landing import (
    discover_archived_files, log_rejected_files, validate_object_files, validate_unrecognised_files,
)
from ..framework.run_context import RunContext
from ..framework.schema_evolution import (
    EXECUTION_LOG_V2_COLUMNS, OBJECT_CONFIG_V2_COLUMNS, OBJECT_STATE_V2_COLUMNS, ensure_columns,
    sync_column_comments,
)
from ..framework.sql_runner import run_sql_file
from ..framework.stage import LH_STAGE_COLUMNS, excluded_columns_present
from ..framework.stage_load import archive_loaded_files, load_object_to_stage

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

LH_NAMES = {c.name for c in LH_STAGE_COLUMNS}


@dataclass
class StageModelResult:
    """What one model run did (returned to the runner as JSON through dbutils.notebook.exit)."""
    object_name: str
    stage_table: str
    status: str = "SKIPPED"
    batch_id: int | None = None
    files_rejected: int = 0
    files_pending: int = 0
    files_loaded: int = 0
    rows_loaded: int = 0
    rows_flagged_deleted: int = 0
    watermark_epoch_before: int | None = None
    watermark_epoch_after: int | None = None
    files_archived: int = 0
    message: str | None = None
    notes: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


# ---------------------------------------------------------------------------- paths
def ddl_path(repo_root: str, obj: ObjectConfig) -> str:
    """sql/stage/<schema>/<table>.sql for the object (schema = stage_<system of record>)."""
    schema, table = obj.stage_table.split(".")[-2:]
    return os.path.join(repo_root, "sql", "stage", schema, f"{table}.sql")


def model_path(obj: ObjectConfig) -> str:
    """Notebook path of the object's model, relative to notebooks/stage/."""
    schema, table = obj.stage_table.split(".")[-2:]
    return f"./models/{schema}/{table}"


# ---------------------------------------------------------------------------- once per run
def prepare_stage_metadata(spark: "SparkSession", cfg: FrameworkConfig, repo_root: str) -> None:
    """Metadata columns added since Phase 3, batch_log, and the object_config seed (safe to re-run)."""
    for table, cols in (("object_config", OBJECT_CONFIG_V2_COLUMNS), ("execution_log", EXECUTION_LOG_V2_COLUMNS),
                        ("object_state", OBJECT_STATE_V2_COLUMNS)):
        ensure_columns(spark, cfg.table(table), cols)
        sync_column_comments(spark, cfg.table(table), cols)
    ensure_batch_log(spark, cfg)
    run_sql_file(spark, os.path.join(repo_root, "sql", "metadata", "02_seed_object_config.sql"), verbose=False)


def reject_unrecognised_files(spark: "SparkSession", cfg: FrameworkConfig, ctx: RunContext,
                              run_date: date) -> list[str]:
    """Files in raw/ that belong to no configured object (e.g. payment.csv) -> error/ + error_log."""
    unknown = validate_unrecognised_files(cfg, load_object_configs(spark, cfg), run_date=run_date)
    if unknown.rejected:
        log_rejected_files(spark, cfg, ctx, None, unknown)
    return sorted(unknown.moved)


# ---------------------------------------------------------------------------- per model
def get_object(spark: "SparkSession", cfg: FrameworkConfig, object_name: str) -> ObjectConfig:
    found = load_object_configs(spark, cfg, [object_name])
    if not found:
        raise ValueError(f"'{object_name}' is not an active object in {cfg.table('object_config')}")
    return found[0]


def create_stage_table(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig, repo_root: str, *,
                       full_refresh: bool = False) -> tuple[str, list[str]]:
    """Create the model's table from its DDL file (like dbt materialising a model). Returns (table, notes).

    * full_refresh = drop first; the load then refills the empty table from archive/ (watermark 0).
    * object_config.excluded_columns still in the table are dropped in place (Delta column mapping, rows stay).
    """
    table = cfg.qualify(obj.stage_table)
    path = ddl_path(repo_root, obj)
    if not os.path.exists(path):
        raise FileNotFoundError(f"No DDL for {table}: create {os.path.relpath(path, repo_root)}")
    notes = []
    schema = table.rsplit(".", 1)[0]
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT 'Stage: deliveries from {obj.source_system} - "
              f"business columns as delivered (STRING) + LH columns'")
    if full_refresh and spark.catalog.tableExists(table):
        spark.sql(f"DROP TABLE {table}")
        notes.append("full refresh: table dropped and recreated")
    run_sql_file(spark, path, verbose=False)
    if dropped := excluded_columns_present(spark, table, obj):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', "
                  f"'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')")
        spark.sql(f"ALTER TABLE {table} DROP COLUMNS ({', '.join(f'`{c}`' for c in dropped)})")
        notes.append(f"dropped excluded column(s) {dropped}")
    sync_column_comments(spark, table, LH_STAGE_COLUMNS)
    return table, notes


def get_increment_stage(spark: "SparkSession", object_name: str, *, cfg: FrameworkConfig, ctx: RunContext,
                        repo_root: str, run_date: date | None = None, through_load_date: str | None = None,
                        full_refresh: bool = False, archive_loaded: bool = True,
                        prepare: bool = True) -> StageModelResult:
    """Load one Stage table incrementally from the landing volume. The only function a model calls.

    Incremental on two levels: new files only (not yet in the table / execution_log), and inside each file only
    rows with epoch(<object_config.watermark_column>) > object_state.last_watermark_epoch.
    Batch: the run's 5-digit batch id (shared by every model of the same run_id), allocated only when a file is
    pending and given back when nothing was loaded.
    """
    run_date = run_date or date.today()
    if prepare:
        prepare_stage_metadata(spark, cfg, repo_root)
    obj = get_object(spark, cfg, object_name)
    table, notes = create_stage_table(spark, cfg, obj, repo_root, full_refresh=full_refresh)
    out = StageModelResult(obj.object_name, table, notes=notes)

    # File checks: bad files -> error/<system>/YYYY/MM/DD/ + error_log
    checked = validate_object_files(cfg, obj, run_date=run_date)
    if checked.rejected:
        log_rejected_files(spark, cfg, ctx, obj, checked)
    out.files_rejected = len(checked.rejected)

    # New files wait in raw/; archived ones are read only when the table lacks them (empty / refreshed table)
    files = checked.valid + discover_archived_files(cfg, obj)
    if through_load_date:
        files = [f for f in files if (f.load_date_text or "") <= through_load_date]

    business = [c for c in spark.table(table).columns if c not in LH_NAMES]
    batch = LazyBatch(spark, cfg, ctx)
    res = load_object_to_stage(spark, cfg, ctx, obj, files, stage_table=table, business_columns=business,
                               get_batch_id=batch, run_date=run_date)
    archived = archive_loaded_files(cfg, res.archive_targets) if archive_loaded else {}
    if batch.release_if_unused():
        notes.append("nothing loaded: batch id given back")

    out.status, out.batch_id, out.message = res.status, res.batch_id, res.message
    out.files_pending, out.files_loaded = res.files_pending, res.files_loaded
    out.rows_loaded, out.rows_flagged_deleted = res.rows_loaded, res.rows_flagged_deleted
    out.watermark_epoch_before, out.watermark_epoch_after = res.watermark_before, res.watermark_after
    out.files_archived = len(archived)
    return out


RESULT_SCHEMA = ("object_name STRING, stage_table STRING, status STRING, batch_id INT, files_rejected INT, "
                 "files_pending INT, files_loaded INT, rows_loaded BIGINT, rows_flagged_deleted BIGINT, "
                 "watermark_epoch_before BIGINT, watermark_epoch_after BIGINT, files_archived INT, message STRING, "
                 "notes ARRAY<STRING>")


def results_dataframe(spark: "SparkSession", results: list[dict]):
    """Model results (dicts from StageModelResult.as_dict) -> one DataFrame for display."""
    names = [c.split()[0] for c in RESULT_SCHEMA.split(", ")]
    return spark.createDataFrame([tuple(r.get(n) for n in names) for r in results], RESULT_SCHEMA)
