# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Bronze load macro: stage batches -> bronze (one row per business key), MERGE with CDC.

    get_increment_bronze(spark, object_name="customers", cfg=cfg, ctx=ctx)

Everything comes from the object's BRONZE row in metadata.object_config:
    source_location = the stage table, target_table = bronze_<system>.<object>, business_key = the MERGE key,
    delta_column = LH_LOADED_DTS (when the row was loaded into stage). The bronze watermark is that time in epoch
    milliseconds (UTC), like the stage watermark: the load time of the last stage batch merged, e.g. 1798471200123.
The version of a record is the source delta column of the STAGE row (SYSTEMMODIFIEDDATE / LASTMODIFIEDDATE).

Steps (stage rows with unix_millis(LH_LOADED_DTS) > object_state.watermark, layer BRONZE):

    0. reload   object_config BRONZE row last_execution_status = RELOAD: empty the bronze table, watermark 0
    1. batches  the stage batches loaded after the watermark (one LH_BATCH_ID each), oldest batch first
    2. latest   per batch and delivered file (LH_SOURCE_FILE_PATH, in delivery order), one row per business key:
                the newest version (delta column in epoch ms, then LH_ROW_ID); rows without a business key are
                skipped. A batch normally holds one file per table; after a stage RELOAD it holds them all, and
                merging file by file keeps every version as its own bronze commit for silver SCD2
    3. MERGE    into bronze on the business key (one MERGE per file)
                  new key                 -> INSERT (LH_OPERATION_CHANGE = INSERT, or DELETE if it arrives deleted),
                                             next LH_ROW_ID
                  newer version of a key  -> UPDATE (UPDATE; DELETE when the source deleted it; INSERT when a deleted
                                             key comes back) - LH_ROW_ID and LH_CREATED_DTS stay
                  same or older version   -> nothing (a re-run or an old batch never overwrites newer data)
                Deletes are soft: the row stays, LH_IS_DELETED = true, LH_IS_ACTIVE = false, LH_DELETED_DTS set.
    4. state    object_state (layer BRONZE): watermark = max epoch ms of LH_LOADED_DTS in that stage batch

An older object_state BRONZE row that still holds a stage LH_BATCH_ID (delta_column LH_BATCH_ID) is converted to
epoch ms on the next run: the load time of the last stage batch it had merged, so nothing is merged twice.

The watermark moves after every batch, so a failure stops at that batch and the next run starts from it again
(self-healing); because step 3 ignores versions it already holds, replaying a batch changes nothing.
One execution_log row per stage batch (rows inserted / updated / deleted by its MERGE).

The bronze tables are created by sql/bronze/<schema>/<table>.sql (run once in the SQL Editor; no DDL from code).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..framework.batch import allocate_batch
from ..framework.config import FrameworkConfig, ObjectConfig
from ..framework.errors import ErrorType, Severity, error_trace, log_error
from ..framework.execution import ExecutionLogger, Layer
from ..framework.run_context import RunContext
from ..framework.stage import LH_STAGE_COLUMNS
from ..framework.stage_load import epoch_millis
from ..framework.state import get_state, mark_failure, mark_success
from .stage import delta_column_of, get_object

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

BRONZE_DELTA_COLUMN = "LH_LOADED_DTS"        # object_config / object_state delta_column of the BRONZE rows
LEGACY_BRONZE_DELTA_COLUMN = "LH_BATCH_ID"   # before epoch watermarks: the bronze watermark was a stage batch id
INACTIVE_VALUES = ("FALSE", "0", "N", "NO")  # business IS_ACTIVE values that mean inactive

# LH columns of every bronze table, always first, in this order (sql/bronze/<schema>/<table>.sql)
LH_BRONZE_COLUMNS: list[tuple[str, str, str]] = [
    ("LH_ROW_ID", "BIGINT", "Record sequence number 1, 2, 3 ... unique within the table; given when the key is first "
                            "inserted and kept on every update"),
    ("LH_KEY_HASH", "STRING", "MD5 of the business key value(s) joined with | (customers: md5 of the CUSTOMER_ID value)"),
    ("LH_ROW_HASH", "STRING", "MD5 of all business columns joined with || : changes when any business value changes"),
    ("LH_BATCH_ID", "INT", "5-digit batch of the bronze run that last changed the row (metadata.batch_log)"),
    ("LH_STAGE_BATCH_ID", "INT", "Stage LH_BATCH_ID of the version held"),
    ("LH_STAGE_ROW_ID", "BIGINT", "Stage LH_ROW_ID of the version held (lineage back to the stage row)"),
    ("LH_SOURCE_SYSTEM", "STRING", "System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA"),
    ("LH_SOURCE_FILE_NAME", "STRING", "Source feed (object), e.g. customers"),
    ("LH_SOURCE_FILE_PATH", "STRING", "Archive path of the delivery the version came from (stage LH_SOURCE_FILE_PATH)"),
    ("LH_SRC_CHANGE_DTS", "TIMESTAMP", "When the record changed in the source (stage LH_SRC_CHANGE_DTS)"),
    ("LH_DELTA_MS", "BIGINT", "Version: the source delta column (object_config STAGE delta_column) in epoch milliseconds"),
    ("LH_OPERATION_CHANGE", "STRING", "Last change applied by the MERGE: INSERT | UPDATE | DELETE"),
    ("LH_IS_DELETED", "BOOLEAN", "true = deleted in the source (soft delete: the row is kept)"),
    ("LH_IS_ACTIVE", "BOOLEAN", "true = not deleted and the business IS_ACTIVE (when the table has one) is not false"),
    ("LH_IS_CURRENT", "BOOLEAN", "true = the row holds the current version of the key (always true in bronze: one row "
                                 "per key; silver SCD2 keeps history rows with false)"),
    ("LH_CREATED_DTS", "TIMESTAMP", "When the key was first inserted into bronze"),
    ("LH_UPDATED_DTS", "TIMESTAMP", "When the row was last changed by a MERGE"),
    ("LH_DELETED_DTS", "TIMESTAMP", "When the source delete was applied (NULL while the key exists)"),
]
LH_BRONZE_COLUMN_NAMES = [c[0] for c in LH_BRONZE_COLUMNS]
LH_STAGE_NAMES = {c.name for c in LH_STAGE_COLUMNS}


def _q(col: str) -> str:
    return f"`{col}`"


def key_hash(business_key: list[str]):
    """MD5 of the business key value(s), joined with | (the same expression the checks recompute)."""
    from pyspark.sql import functions as F
    return F.md5(F.concat_ws("|", *[F.col(_q(k)).cast("string") for k in business_key]))


def row_hash(business_columns: list[str]):
    """MD5 of all business columns (NULL written as <NULL>), joined with ||."""
    from pyspark.sql import functions as F
    return F.md5(F.concat_ws("||", *[F.coalesce(F.col(_q(c)).cast("string"), F.lit("<NULL>"))
                                     for c in business_columns]))


def stage_versions(stage: "DataFrame", *, business_key: list[str], business_columns: list[str], delta_column: str,
                   bronze_batch_id: int) -> "DataFrame":
    """Stage rows -> the bronze source of one MERGE: latest version per key, LH columns computed (no LH_ROW_ID)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    key_ok = F.lit(True)
    for k in business_key:
        key_ok = key_ok & F.col(_q(k)).isNotNull() & (F.trim(F.col(_q(k))) != "")
    delta_ms = epoch_millis(delta_column)
    latest = Window.partitionBy(*[F.col(_q(k)) for k in business_key]).orderBy(
        F.coalesce(delta_ms, F.lit(-1)).desc(), F.col("LH_ROW_ID").desc())
    rows = (stage.where(key_ok)
                 .withColumn("_rn", F.row_number().over(latest))
                 .where("_rn = 1").drop("_rn"))
    deleted = F.coalesce(F.col("LH_DELETE_FLAG"), F.lit(False))
    active = ~deleted
    if "IS_ACTIVE" in business_columns:
        active = active & ~F.coalesce(F.upper(F.trim(F.col("IS_ACTIVE"))).isin(*INACTIVE_VALUES), F.lit(False))
    return rows.select(
        key_hash(business_key).alias("LH_KEY_HASH"),
        row_hash(business_columns).alias("LH_ROW_HASH"),
        F.lit(int(bronze_batch_id)).cast("int").alias("LH_BATCH_ID"),
        F.col("LH_BATCH_ID").cast("int").alias("LH_STAGE_BATCH_ID"),
        F.col("LH_ROW_ID").cast("bigint").alias("LH_STAGE_ROW_ID"),
        F.col("LH_SOURCE_SYSTEM"), F.col("LH_SOURCE_FILE_NAME"), F.col("LH_SOURCE_FILE_PATH"),
        F.col("LH_SRC_CHANGE_DTS"),
        delta_ms.cast("bigint").alias("LH_DELTA_MS"),
        deleted.alias("LH_IS_DELETED"),
        active.alias("LH_IS_ACTIVE"),
        *[F.col(_q(c)) for c in business_columns],
    )


def with_row_ids(src: "DataFrame", bronze: "DataFrame", business_key: list[str]) -> "DataFrame":
    """LH_ROW_ID for keys bronze does not hold yet: max(LH_ROW_ID) + 1, 2, ... in stage row order (NULL for keys
    bronze already holds - their LH_ROW_ID never changes)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    offset = int(bronze.agg(F.coalesce(F.max("LH_ROW_ID"), F.lit(0))).first()[0])
    keys = bronze.select(*[F.col(_q(k)) for k in business_key])
    new = (src.join(keys, business_key, "left_anti")
              .withColumn("LH_ROW_ID", (F.row_number().over(Window.orderBy("LH_STAGE_ROW_ID")) + F.lit(offset))
                          .cast("bigint")))
    old = src.join(keys, business_key, "left_semi").withColumn("LH_ROW_ID", F.lit(None).cast("bigint"))
    return new.unionByName(old)


def merge_sql(bronze_table: str, source_view: str, business_key: list[str], business_columns: list[str]) -> str:
    """The MERGE of one stage batch into bronze (see the module docstring for the rules)."""
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in business_key)
    newer = ("(s.LH_DELTA_MS > t.LH_DELTA_MS OR t.LH_DELTA_MS IS NULL"
             " OR (s.LH_DELTA_MS = t.LH_DELTA_MS AND s.LH_STAGE_BATCH_ID > t.LH_STAGE_BATCH_ID"
             " AND s.LH_ROW_HASH <> t.LH_ROW_HASH))")
    copied = ["LH_KEY_HASH", "LH_ROW_HASH", "LH_BATCH_ID", "LH_STAGE_BATCH_ID", "LH_STAGE_ROW_ID", "LH_SOURCE_SYSTEM",
              "LH_SOURCE_FILE_NAME", "LH_SOURCE_FILE_PATH", "LH_SRC_CHANGE_DTS", "LH_DELTA_MS",
              "LH_IS_DELETED", "LH_IS_ACTIVE", *business_columns]
    update_set = ",\n          ".join(
        [f"t.{_q(c)} = s.{_q(c)}" for c in copied] + [
            "t.LH_OPERATION_CHANGE = CASE WHEN s.LH_IS_DELETED THEN 'DELETE' "
            "WHEN t.LH_IS_DELETED THEN 'INSERT' ELSE 'UPDATE' END",
            "t.LH_IS_CURRENT = true",
            "t.LH_UPDATED_DTS = current_timestamp()",
            "t.LH_DELETED_DTS = CASE WHEN s.LH_IS_DELETED THEN coalesce(t.LH_DELETED_DTS, current_timestamp()) END",
        ])
    insert_cols = ["LH_ROW_ID", *copied, "LH_OPERATION_CHANGE", "LH_IS_CURRENT", "LH_CREATED_DTS", "LH_UPDATED_DTS",
                   "LH_DELETED_DTS"]
    insert_vals = ["s.LH_ROW_ID", *[f"s.{_q(c)}" for c in copied],
                   "CASE WHEN s.LH_IS_DELETED THEN 'DELETE' ELSE 'INSERT' END", "true", "current_timestamp()",
                   "current_timestamp()", "CASE WHEN s.LH_IS_DELETED THEN current_timestamp() END"]
    return f"""
        MERGE INTO {bronze_table} AS t
        USING {source_view} AS s
        ON {on}
        WHEN MATCHED AND {newer} THEN UPDATE SET
          {update_set}
        WHEN NOT MATCHED THEN INSERT ({", ".join(_q(c) for c in insert_cols)})
        VALUES ({", ".join(insert_vals)})
    """


def stage_load_millis():
    """Epoch milliseconds (UTC) of the stage LH_LOADED_DTS column - the unit of the bronze watermark."""
    from pyspark.sql import functions as F

    return F.expr("unix_millis(LH_LOADED_DTS)")


def bronze_watermark(spark: "SparkSession", cfg: FrameworkConfig, object_id: int, bronze_table: str) -> int:
    """The bronze watermark: epoch ms of the stage LH_LOADED_DTS of the last stage batch merged (0 = start from the
    first batch; also when the bronze table is empty)."""
    if spark.table(bronze_table).limit(1).count() == 0:
        return 0
    return int(get_state(spark, cfg, object_id, Layer.BRONZE).get("watermark") or 0)


def migrate_bronze_watermark(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig,
                             stage_table: str) -> None:
    """Convert an old BRONZE watermark (a stage LH_BATCH_ID, delta_column LH_BATCH_ID) to epoch ms: the latest
    LH_LOADED_DTS of the stage batches it had merged. Does nothing when the watermark is already epoch ms."""
    from pyspark.sql import functions as F

    state = get_state(spark, cfg, obj.object_id, Layer.BRONZE)
    if (state.get("delta_column") or "").upper() != LEGACY_BRONZE_DELTA_COLUMN:
        return
    old = int(state.get("watermark") or 0)
    new = int(spark.table(stage_table).where(F.col("LH_BATCH_ID") <= F.lit(old))
              .agg(F.coalesce(F.max(stage_load_millis()), F.lit(0))).first()[0])
    spark.sql(f"""UPDATE {cfg.table('object_state')} SET watermark = :wm, delta_column = :col,
                  updated_at = current_timestamp() WHERE object_id = :object_id AND layer = 'BRONZE'""",
              args={"wm": new, "col": BRONZE_DELTA_COLUMN, "object_id": obj.object_id})
    print(f"{obj.object_name}: bronze watermark converted from stage batch {old} to epoch ms {new} "
          f"(LH_LOADED_DTS {spark.sql('SELECT timestamp_millis(:w)', args={'w': new}).first()[0]})")


def start_bronze_reload(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig) -> None:
    """BRONZE row last_execution_status = RELOAD: empty the bronze table and set its watermark to 0, so this run
    merges every stage batch again."""
    spark.sql(f"TRUNCATE TABLE {obj.target_table}")
    spark.sql(f"""UPDATE {cfg.table('object_state')} SET watermark = 0, delta_column = :col,
                  updated_at = current_timestamp() WHERE object_id = :object_id AND layer = 'BRONZE'""",
              args={"col": BRONZE_DELTA_COLUMN, "object_id": obj.object_id})
    print(f"RELOAD {obj.object_name}: {obj.target_table} emptied, bronze watermark 0")


def get_increment_bronze(spark: "SparkSession", *, object_name: str, cfg: FrameworkConfig,
                         ctx: RunContext) -> list[dict]:
    """MERGE every stage batch loaded after the bronze watermark into bronze, oldest first. One dict per batch."""
    from pyspark.sql import functions as F

    obj = get_object(spark, cfg, object_name, Layer.BRONZE)
    stage_table, bronze_table, business_key = obj.source_location, obj.target_table, obj.business_key_columns
    if (obj.delta_column or "").upper() != BRONZE_DELTA_COLUMN:
        raise ValueError(f"object_config BRONZE delta_column for '{object_name}' must be {BRONZE_DELTA_COLUMN}, "
                         f"not {obj.delta_column} - re-run sql/metadata/02_seed_object_config.sql")
    if not business_key:
        raise ValueError(f"object_config BRONZE business_key is empty for '{object_name}'")
    delta_column = delta_column_of(get_object(spark, cfg, object_name, Layer.STAGE))   # the record version
    for t in (stage_table, bronze_table):
        if not spark.catalog.tableExists(t):
            raise ValueError(f"{t} does not exist - run its DDL script once in the SQL Editor")
    bronze_cols = spark.table(bronze_table).columns
    business = [c for c in spark.table(stage_table).columns if c not in LH_STAGE_NAMES]
    missing = [c for c in business if c not in bronze_cols]
    if missing:
        add = ", ".join(f"{c} STRING" for c in missing)
        raise ValueError(f"Stage column(s) {missing} are not in {bronze_table}. Add them to its DDL script and run: "
                         f"ALTER TABLE {bronze_table} ADD COLUMNS ({add})")
    bad_key = [k for k in business_key if k not in business]
    if bad_key:
        raise ValueError(f"business key column(s) {bad_key} are not columns of {stage_table}")

    if obj.wants_reload:
        start_bronze_reload(spark, cfg, obj)
    else:
        migrate_bronze_watermark(spark, cfg, obj, stage_table)
    watermark = bronze_watermark(spark, cfg, obj.object_id, bronze_table)
    stage = spark.table(stage_table).where(stage_load_millis() > F.lit(watermark))
    batches = [int(r["b"]) for r in
               stage.groupBy(F.col("LH_BATCH_ID").alias("b")).agg(F.min(stage_load_millis()).alias("t"))
               .orderBy("t", "b").collect()]
    print(f"{object_name}: {stage_table} -> {bronze_table}; bronze watermark = {watermark} epoch ms "
          f"(stage LH_LOADED_DTS); {len(batches)} stage batch(es) to merge: {batches}")
    if not batches:
        return []
    bronze_batch = allocate_batch(spark, cfg, ctx).batch_id      # one batch id per bronze run (batch_log)
    run_ctx = ctx.with_batch(bronze_batch)
    view = f"_bronze_src_{object_name}"
    results = []
    for stage_batch in batches:
        with ExecutionLogger(spark, cfg, run_ctx, obj, Layer.BRONZE) as ex:
            try:
                batch_rows = stage.where(F.col("LH_BATCH_ID") == F.lit(stage_batch))
                n_stage = batch_rows.count()
                batch_wm = int(batch_rows.agg(F.max(stage_load_millis())).first()[0])
                # one MERGE per delivered file, in delivery order: a batch normally holds one file per table, but a
                # stage RELOAD puts every archived file in one batch - merging file by file keeps each version as
                # its own bronze commit, so silver (Change Data Feed) still sees every SCD2 version
                files = [r["f"] for r in batch_rows.groupBy(F.col("LH_SOURCE_FILE_PATH").alias("f"))
                         .agg(F.min("LH_ROW_ID").alias("r")).orderBy("r").collect()]
                n_keys = 0
                for f in files:
                    file_rows = batch_rows.where(F.col("LH_SOURCE_FILE_PATH").eqNullSafe(F.lit(f)))
                    src = stage_versions(file_rows, business_key=business_key, business_columns=business,
                                         delta_column=delta_column, bronze_batch_id=bronze_batch)
                    src = with_row_ids(src, spark.table(bronze_table), business_key)
                    n_keys += src.count()
                    src.createOrReplaceTempView(view)
                    spark.sql(merge_sql(bronze_table, view, business_key, business))
                ops = {r["op"]: int(r["n"]) for r in (
                    spark.table(bronze_table)
                    .where((F.col("LH_BATCH_ID") == bronze_batch) & (F.col("LH_STAGE_BATCH_ID") == stage_batch))
                    .groupBy(F.col("LH_OPERATION_CHANGE").alias("op")).count().withColumnRenamed("count", "n")
                    .collect())}
                ex.counts.inserted = ops.get("INSERT", 0)
                ex.counts.updated = ops.get("UPDATE", 0)
                ex.counts.deleted = ops.get("DELETE", 0)
            except Exception as e:
                mark_failure(spark, cfg, obj.object_id, Layer.BRONZE)
                e.execution_error_id = log_error(
                    spark, cfg, run_ctx, error_type=ErrorType.RUNTIME, error_code=type(e).__name__,
                    error_message=f"{type(e).__name__}: {e} (stage batch {stage_batch})", severity=Severity.CRITICAL, record_payload=error_trace(e),
                    execution_id=ex.execution_id, object_id=obj.object_id, object_name=object_name,
                    layer=Layer.BRONZE)
                raise
        mark_success(spark, cfg, obj.object_id, Layer.BRONZE, ctx.run_id, None, watermark=batch_wm,
                     delta_column=BRONZE_DELTA_COLUMN)
        result = {"stage_batch": stage_batch, "watermark": batch_wm, "bronze_batch": bronze_batch,
                  "stage_rows": n_stage, "keys": n_keys, "inserted": ex.counts.inserted,
                  "updated": ex.counts.updated, "deleted": ex.counts.deleted, "execution_id": ex.execution_id}
        print(f"  stage batch {stage_batch}: {n_stage} stage rows, {n_keys} keys -> inserted {ex.counts.inserted}, "
              f"updated {ex.counts.updated}, deleted {ex.counts.deleted}; watermark {batch_wm} epoch ms "
              f"(bronze batch {bronze_batch})")
        results.append(result)
    spark.catalog.dropTempView(view)
    return results
