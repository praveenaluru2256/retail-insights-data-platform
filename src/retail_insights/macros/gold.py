# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Gold load macro: silver -> gold.dim_* / gold.fact_* (star schema for Power BI), incremental MERGE.

    get_increment_gold(spark, object_name="fact_sales", build_sql=BUILD_SQL, cfg=cfg, ctx=ctx)

Configuration: the object's GOLD row in metadata.object_config (object_id 101+): source_location = the main silver
table, target_table = gold.<table>, business_key = the MERGE key (e.g. CUSTOMER_SK, ORDER_ITEM_ID),
delta_column = LH_BATCH_ID (silver batch), scd_type = 2 / 1 for dimensions.
The business logic is BUILD_SQL in the table's notebook (notebooks/gold/<table>.py): a SELECT that returns the gold
columns plus LH_SOURCE_BATCH_ID for the silver rows changed since {watermark}.

Steps of one run:

    0. reload     GOLD row last_execution_status = RELOAD: empty the table, watermark 0 (everything is rebuilt)
    1. build      run BUILD_SQL with {watermark} = object_state.watermark (layer GOLD): the silver rows with
                  LH_BATCH_ID > watermark, and (facts) the rows that point to an unknown dimension member (-1) -
                  self-healing for late-arriving dimensions: they get their real key once the dimension has it
    2. merge      into gold by the business key: new -> INSERT, LH_ROW_HASH changed -> UPDATE, same -> nothing
    3. state      object_state (GOLD): watermark = the highest silver LH_BATCH_ID read (only after success, so a
                  failed run is simply built again by the next one - self-healing, run level)

Dimensions use the silver surrogate key (LH_SK) as their key: an SCD2 dimension has one row per version, and facts
pick the version that was valid when the event happened (point-in-time join on EFFECTIVE_FROM / EFFECTIVE_TO).
Every dimension has an unknown member (-1; dim_promotion also 0 = no promotion).
The gold tables are created by sql/gold/<table>.sql and the KPI views by sql/gold/views/<view>.sql (SQL Editor).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ..framework.batch import allocate_batch
from ..framework.config import FrameworkConfig, ObjectConfig
from ..framework.errors import ErrorType, Severity, error_trace, log_error
from ..framework.execution import ExecutionLogger, Layer
from ..framework.run_context import RunContext
from ..framework.state import get_state, mark_failure, mark_success
from .stage import get_object

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession

GOLD_DELTA_COLUMN = "LH_BATCH_ID"     # object_config / object_state delta_column of the GOLD rows (silver batch)

# LH columns of every gold table, always last (business columns first, for Power BI)
LH_GOLD_COLUMNS: list[tuple[str, str, str]] = [
    ("LH_SOURCE_BATCH_ID", "INT", "Highest silver LH_BATCH_ID the row was built from (lineage)"),
    ("LH_ROW_HASH", "STRING", "MD5 of the gold business columns (change detection)"),
    ("LH_BATCH_ID", "INT", "5-digit batch of the gold run that last changed the row (metadata.batch_log)"),
    ("LH_CREATED_DTS", "TIMESTAMP", "When the row was inserted into gold"),
    ("LH_UPDATED_DTS", "TIMESTAMP", "When the row was last changed in gold"),
]
LH_GOLD_COLUMN_NAMES = [c[0] for c in LH_GOLD_COLUMNS]


def _q(col: str) -> str:
    return f"`{col}`"


def gold_watermark(spark: "SparkSession", cfg: FrameworkConfig, object_id: int, target_table: str) -> int:
    """The highest silver LH_BATCH_ID built into the gold table (0 = build everything; also for an empty table)."""
    if spark.table(target_table).limit(1).count() == 0:
        return 0
    return int(get_state(spark, cfg, object_id, Layer.GOLD).get("watermark") or 0)


def merge_sql(target_table: str, source_view: str, key: list[str], business_columns: list[str]) -> str:
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in key)
    cols = business_columns + LH_GOLD_COLUMN_NAMES
    update = ", ".join(f"t.{_q(c)} = s.{_q(c)}" for c in cols if c != "LH_CREATED_DTS")
    return f"""
        MERGE INTO {target_table} AS t
        USING (SELECT * FROM {source_view} WHERE _action IN ('NEW', 'CHANGED')) AS s
        ON {on}
        WHEN MATCHED AND s._action = 'CHANGED' THEN UPDATE SET {update}
        WHEN NOT MATCHED AND s._action = 'NEW' THEN INSERT ({", ".join(_q(c) for c in cols)})
        VALUES ({", ".join("s." + _q(c) for c in cols)})
    """


def _start_reload(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig) -> None:
    spark.sql(f"TRUNCATE TABLE {obj.target_table}")
    spark.sql(f"""UPDATE {cfg.table('object_state')} SET watermark = 0, delta_column = :col,
                  updated_at = current_timestamp() WHERE object_id = :object_id AND layer = 'GOLD'""",
              args={"col": GOLD_DELTA_COLUMN, "object_id": obj.object_id})
    print(f"RELOAD {obj.object_name}: {obj.target_table} emptied, gold watermark 0")


def get_increment_gold(spark: "SparkSession", *, object_name: str, build_sql: str, cfg: FrameworkConfig,
                       ctx: RunContext) -> dict:
    """Build the gold rows changed since the watermark and MERGE them. Returns the counts of the run."""
    from pyspark.sql import functions as F

    obj = get_object(spark, cfg, object_name, Layer.GOLD)
    target, key = obj.target_table, obj.business_key_columns
    if not spark.catalog.tableExists(target):
        raise ValueError(f"{target} does not exist - run sql/gold/{object_name}.sql once in the SQL Editor")
    if obj.wants_reload:
        _start_reload(spark, cfg, obj)
    watermark = gold_watermark(spark, cfg, obj.object_id, target)
    src = spark.sql(build_sql.replace("{watermark}", str(int(watermark))))
    business = [c for c in src.columns if c != "LH_SOURCE_BATCH_ID"]
    missing = [c for c in business + LH_GOLD_COLUMN_NAMES if c not in spark.table(target).columns]
    if missing:
        raise ValueError(f"Column(s) {missing} of BUILD_SQL are not in {target}: add them to sql/gold/"
                         f"{object_name}.sql and run the matching ALTER TABLE ... ADD COLUMNS in the SQL Editor")
    bad_key = [k for k in key if k not in business]
    if bad_key:
        raise ValueError(f"business key column(s) {bad_key} are not returned by BUILD_SQL of {object_name}")
    hashed = F.md5(F.concat_ws("||", *[F.coalesce(F.col(_q(c)).cast("string"), F.lit("<NULL>"))
                                      for c in business]))
    # no .cache(): on serverless it materialises the DataFrame into a session volume (Unity Catalog volume quota,
    # 50 on Free Edition); BUILD_SQL is re-read instead - same snapshot, nothing changes between the steps
    rows = src.withColumn("LH_ROW_HASH", hashed)
    n_rows = rows.count()
    high = int(rows.agg(F.coalesce(F.max("LH_SOURCE_BATCH_ID"), F.lit(0))).first()[0])
    new_watermark = max(watermark, high)
    print(f"{object_name}: -> {target}; gold watermark = silver batch {watermark}; {n_rows} row(s) built from silver "
          f"(highest silver batch {high})")
    result = {"rows": n_rows, "inserted": 0, "updated": 0, "unchanged": 0, "watermark": new_watermark,
              "gold_batch": None, "execution_id": None}
    if n_rows == 0:
        mark_success(spark, cfg, obj.object_id, Layer.GOLD, ctx.run_id, None, watermark=new_watermark,
                     delta_column=GOLD_DELTA_COLUMN)
        return result
    gold_batch = allocate_batch(spark, cfg, ctx).batch_id
    run_ctx = ctx.with_batch(gold_batch)
    view = f"_gold_src_{object_name}"
    with ExecutionLogger(spark, cfg, run_ctx, obj, Layer.GOLD) as ex:
        try:
            current = spark.table(target).select(*[F.col(_q(k)) for k in key],
                                                 F.col("LH_ROW_HASH").alias("_t_hash"),
                                                 F.col("LH_CREATED_DTS").alias("_t_created"))
            cls = (rows.join(current, key, "left")
                   .withColumn("_action", F.when(F.col("_t_hash").isNull(), "NEW")
                               .when(F.col("_t_hash") != F.col("LH_ROW_HASH"), "CHANGED").otherwise("SAME"))
                   .withColumn("LH_BATCH_ID", F.lit(int(gold_batch)).cast("int"))
                   .withColumn("LH_CREATED_DTS", F.coalesce(F.col("_t_created"), F.current_timestamp()))
                   .withColumn("LH_UPDATED_DTS", F.current_timestamp())
                   .withColumn("LH_SOURCE_BATCH_ID", F.col("LH_SOURCE_BATCH_ID").cast("int")))
            cls.createOrReplaceTempView(view)
            counts = {r["_action"]: int(r["count"]) for r in cls.groupBy("_action").count().collect()}
            spark.sql(merge_sql(target, view, key, business))
            ex.counts.inserted, ex.counts.updated = counts.get("NEW", 0), counts.get("CHANGED", 0)
        except Exception as e:
            mark_failure(spark, cfg, obj.object_id, Layer.GOLD)
            e.execution_error_id = log_error(
                spark, cfg, run_ctx, error_type=ErrorType.RUNTIME, error_code=type(e).__name__,
                error_message=f"{type(e).__name__}: {e}", severity=Severity.CRITICAL, record_payload=error_trace(e), execution_id=ex.execution_id,
                object_id=obj.object_id, object_name=object_name, layer=Layer.GOLD)
            raise
    spark.catalog.dropTempView(view)
    mark_success(spark, cfg, obj.object_id, Layer.GOLD, ctx.run_id, None, watermark=new_watermark,
                 delta_column=GOLD_DELTA_COLUMN)
    result.update(inserted=counts.get("NEW", 0), updated=counts.get("CHANGED", 0), unchanged=counts.get("SAME", 0),
                  gold_batch=gold_batch, execution_id=ex.execution_id)
    print(f"  inserted {result['inserted']}, updated {result['updated']}, unchanged {result['unchanged']}; "
          f"watermark {new_watermark} (gold batch {gold_batch})")
    return result
