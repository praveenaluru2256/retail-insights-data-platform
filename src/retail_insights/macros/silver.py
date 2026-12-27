"""Silver load macro: bronze -> silver_<system>.<table> (typed, cleaned, business columns, SCD1 / SCD2, self-healing).

    get_increment_silver(spark, object_name="customers", spec=SPEC, cfg=cfg, ctx=ctx)

Configuration: the object's SILVER row in metadata.object_config:
    source_location = the bronze table, target_table = silver_<system>.<object>, business_key,
    delta_column = LH_BATCH_ID (bronze batch), scd_type = 1 (latest value) or 2 (history).
The table's business logic (types, cleaning, business columns, reject rules, parents) is the SilverSpec in its
notebook (notebooks/silver/silver_<system>/<table>.py).

Steps of one run:

    0. reload     SILVER row last_execution_status = RELOAD: empty the silver table, clear its quarantine, watermark 0
    1. retry      self-healing, record level: the rows in metadata.silver_quarantine (OPEN or EXHAUSTED) are tried
                  again first, with their current bronze version - e.g. an order whose customer arrived since
    2. batches    then every bronze batch not loaded yet: bronze LH_BATCH_ID > object_state.watermark, oldest first
    3. transform  per row: parse the bronze STRING into its type (DECIMAL, INT, DATE (2 formats), TIMESTAMP, BOOLEAN),
                  clean it (trim, upper / lower / initcap, digits only, defaults), add the business columns
    4. validate   a row is rejected when: the business key is empty, a value is not a valid number / date / boolean,
                  a reject rule of the table is true (e.g. LIST_PRICE <= 0), or a parent is missing in silver
                  (e.g. order_items.PRODUCT_ID not in silver products). Deletes are only checked for the key.
                  Rejected rows -> metadata.silver_quarantine with the reasons (attempts + 1; EXHAUSTED after 3)
    5. merge      the good rows into silver, by LH_KEY_HASH:
                    SCD2: a changed key gets a new version (LH_VERSION + 1, LH_EFFECTIVE_FROM = the change time)
                          and the previous version is closed (LH_IS_CURRENT = false, LH_EFFECTIVE_TO = that time)
                    SCD1: the key's row is updated in place (LH_VERSION + 1)
                  Change detection: LH_ROW_HASH = md5 of the business columns except SYSTEMMODIFIEDDATE /
                  LASTMODIFIEDDATE; a bronze update with no business change only refreshes the tracking columns.
                  Rows that load fix their quarantine entries (status RESOLVED).
    6. state      after each bronze batch: object_state (layer SILVER) watermark = that bronze LH_BATCH_ID
                  (self-healing, batch level: a failure stops there and the next run starts from that batch)

The silver tables are created by sql/silver/silver_<system>/<table>.sql (run once in the SQL Editor).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from ..framework.batch import allocate_batch
from ..framework.config import FrameworkConfig, ObjectConfig
from ..framework.errors import ErrorType, Severity, log_error
from ..framework.execution import ExecutionLogger, Layer
from ..framework.run_context import RunContext
from ..framework.state import get_state, mark_failure, mark_success
from .stage import get_object

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

SILVER_DELTA_COLUMN = "LH_BATCH_ID"     # object_config / object_state delta_column of the SILVER rows (bronze batch)
MAX_ATTEMPTS = 3                       # quarantine: attempts before a row is marked EXHAUSTED (it is still retried)
LOW_DATE = "1900-01-01 00:00:00"       # LH_EFFECTIVE_FROM of version 1 (valid for all history)
HIGH_DATE = "9999-12-31 00:00:00"      # LH_EFFECTIVE_TO of the current version
NOT_HASHED = ("SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE")   # change only, never a new version
TRACKING_COLUMNS = ("LH_BRONZE_BATCH_ID", "LH_BRONZE_ROW_ID", "LH_SRC_CHANGE_DTS")
TRUE_VALUES = ("TRUE", "T", "1", "Y", "YES")
FALSE_VALUES = ("FALSE", "F", "0", "N", "NO")

# LH columns of every silver table, always first, in this order (sql/silver/silver_<system>/<table>.sql)
LH_SILVER_COLUMNS: list[tuple[str, str, str]] = [
    ("LH_SK", "BIGINT", "Surrogate key: one per row (SCD2: per version), 1, 2, 3 ... - the key gold dimensions use"),
    ("LH_KEY_HASH", "STRING", "MD5 of the business key value(s) joined with | (the same value as in bronze)"),
    ("LH_ROW_HASH", "STRING", "MD5 of the business columns except SYSTEMMODIFIEDDATE / LASTMODIFIEDDATE (change detection)"),
    ("LH_VERSION", "INT", "Version of the key: 1 for the first load, + 1 for each business change"),
    ("LH_EFFECTIVE_FROM", "TIMESTAMP", "Start of the version: 1900-01-01 for version 1, else the change time in the source"),
    ("LH_EFFECTIVE_TO", "TIMESTAMP", "End of the version: 9999-12-31 while current (SCD2: the start of the next version)"),
    ("LH_IS_CURRENT", "BOOLEAN", "true = the current version of the key (SCD1: always true)"),
    ("LH_IS_DELETED", "BOOLEAN", "true = deleted in the source (soft delete: the row is kept)"),
    ("LH_IS_ACTIVE", "BOOLEAN", "true = not deleted and the business IS_ACTIVE (when the table has one) is not false"),
    ("LH_OPERATION_CHANGE", "STRING", "Change that created the version: INSERT | UPDATE | DELETE"),
    ("LH_BATCH_ID", "INT", "5-digit batch of the silver run that last changed the row (metadata.batch_log)"),
    ("LH_BRONZE_BATCH_ID", "INT", "Bronze LH_BATCH_ID of the version loaded (lineage)"),
    ("LH_BRONZE_ROW_ID", "BIGINT", "Bronze LH_ROW_ID of the record (lineage)"),
    ("LH_SOURCE_SYSTEM", "STRING", "System of record, e.g. SALESFORCE, WORKDAY, SAP_S4HANA"),
    ("LH_SRC_CHANGE_DTS", "TIMESTAMP", "When the record changed in the source (bronze LH_SRC_CHANGE_DTS)"),
    ("LH_CREATED_DTS", "TIMESTAMP", "When the row was inserted into silver"),
    ("LH_UPDATED_DTS", "TIMESTAMP", "When the row was last changed in silver"),
]
LH_SILVER_COLUMN_NAMES = [c[0] for c in LH_SILVER_COLUMNS]


@dataclass
class SilverSpec:
    """Business logic of one silver table (lives in the table's notebook).

    columns       (name, type, clean): read from the bronze column of the same name, parsed into type
                  (STRING | INT | DECIMAL(p,s) | DATE | TIMESTAMP | BOOLEAN), then cleaned with an SQL template
                  where {v} is the parsed value, e.g. "upper({v})" - None = no cleaning
    derived       (name, type, SQL over the cleaned columns and the enrich aliases): business columns added by silver
    reject_rules  (reason, SQL that is true for a bad row): the row goes to quarantine with the reason
    parents       (column, parent object, parent column): the value must exist in the parent's silver table
                  (any version) when it is not empty - else the row waits in quarantine (late-arriving parent)
    enrich        (parent object, [(column, parent column)], [(parent column, alias)]): columns looked up from the
                  parent's current silver row, for derived columns (aliases are not stored)
    """

    columns: list[tuple[str, str, str | None]]
    derived: list[tuple[str, str, str]] = field(default_factory=list)
    reject_rules: list[tuple[str, str]] = field(default_factory=list)
    parents: list[tuple[str, str, str]] = field(default_factory=list)
    enrich: list[tuple[str, list[tuple[str, str]], list[tuple[str, str]]]] = field(default_factory=list)

    @property
    def business_columns(self) -> list[str]:
        return [c[0] for c in self.columns] + [d[0] for d in self.derived]

    @property
    def column_types(self) -> list[tuple[str, str]]:
        return [(c[0], c[1]) for c in self.columns] + [(d[0], d[1]) for d in self.derived]

    @property
    def hashed_columns(self) -> list[str]:
        return [c for c in self.business_columns if c not in NOT_HASHED]


def _q(col: str) -> str:
    return f"`{col}`"


def parse_sql(col: str, typ: str) -> str:
    """SQL that turns the bronze STRING column into the silver type (NULL when the value is not valid)."""
    raw = f"nullif(trim(CAST({_q(col)} AS STRING)), '')"
    t = typ.upper()
    if t == "STRING":
        return raw
    if t in ("INT", "BIGINT"):
        return f"try_cast(try_cast({raw} AS DECIMAL(38, 6)) AS {t})"
    if t.startswith("DECIMAL"):
        return f"try_cast({raw} AS {t})"
    if t == "DATE":
        return (f"coalesce(to_date(try_to_timestamp({raw}, 'yyyy-MM-dd')), "
                f"to_date(try_to_timestamp({raw}, 'MM/dd/yyyy')), to_date(try_cast({raw} AS TIMESTAMP)))")
    if t == "TIMESTAMP":
        return (f"coalesce(try_cast({raw} AS TIMESTAMP), try_to_timestamp({raw}, 'MM/dd/yyyy HH:mm:ss'), "
                f"try_to_timestamp({raw}, 'MM/dd/yyyy'))")
    if t == "BOOLEAN":
        trues = ", ".join(f"'{v}'" for v in TRUE_VALUES)
        falses = ", ".join(f"'{v}'" for v in FALSE_VALUES)
        return f"CASE WHEN upper({raw}) IN ({trues}) THEN true WHEN upper({raw}) IN ({falses}) THEN false END"
    raise ValueError(f"silver type {typ} is not supported")


def _reasons_array(items: list[tuple[str, str]]) -> str:
    """SQL array of the reasons whose condition is true (items: (SQL string expression, condition))."""
    if not items:
        return "CAST(array() AS ARRAY<STRING>)"
    return ("filter(array(" + ", ".join(f"CASE WHEN {cond} THEN {msg} END" for msg, cond in items)
            + "), x -> x IS NOT NULL)")


def _lit(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def transform_sql(source_view: str, spec: SilverSpec, business_key: list[str], parent_tables: dict[str, str],
                  batch_id: int) -> str:
    """SELECT that turns bronze rows into silver rows (no LH_SK / version yet) with _reasons (empty = good)."""
    cleaned, invalid = [], []
    for name, typ, clean in spec.columns:
        parsed = parse_sql(name, typ)
        cleaned.append(f"{clean.format(v=parsed) if clean else parsed} AS {_q(name)}")
        if typ.upper() != "STRING":
            raw = f"nullif(trim(CAST(b.{_q(name)} AS STRING)), '')"
            invalid.append((f"concat({_lit(name + ' is not a valid ' + typ.split('(')[0].lower() + ': ')}, {raw})",
                            f"{raw} IS NOT NULL AND ({parsed}) IS NULL"))
    joins, lookups = [], []
    for i, (parent, on, cols) in enumerate(spec.enrich):        # parent's current row -> aliases
        keys = [f"{_q(pc)} AS _e{i}_{j}" for j, (_, pc) in enumerate(on)]
        vals = [f"{_q(pc)} AS {_q(a)}" for pc, a in cols]
        cond = " AND ".join(f"e{i}._e{i}_{j} = c.{_q(cc)}" for j, (cc, _) in enumerate(on))
        joins.append(f"LEFT JOIN (SELECT {', '.join(keys + vals)} FROM {parent_tables[parent]} WHERE LH_IS_CURRENT) "
                     f"e{i} ON {cond}")
        lookups += [f"e{i}.{_q(a)}" for _, a in cols]
    parent_checks = []
    for i, (col, parent, pcol) in enumerate(spec.parents):     # parent key must exist in silver (any version)
        joins.append(f"LEFT JOIN (SELECT DISTINCT {_q(pcol)} AS _p{i} FROM {parent_tables[parent]}) p{i} "
                     f"ON p{i}._p{i} = c.{_q(col)}")
        parent_checks.append((f"concat({_lit(f'missing parent: {parent}.{pcol} = ')}, c.{_q(col)})",
                              f"c.{_q(col)} IS NOT NULL AND p{i}._p{i} IS NULL"))
    key_check = [(_lit("business key is empty"), " OR ".join(f"c.{_q(k)} IS NULL" for k in business_key))]
    rules = [(_lit(r), f"coalesce({cond}, false)") for r, cond in spec.reject_rules]
    derived = [f"{sql} AS {_q(n)}" for n, _, sql in spec.derived]
    hashed = ", ".join(f"coalesce(CAST({_q(c)} AS STRING), '<NULL>')" for c in spec.hashed_columns)
    business = ", ".join(_q(c) for c in spec.business_columns)
    active = "NOT LH_IS_DELETED" + (" AND coalesce(IS_ACTIVE, true)" if "IS_ACTIVE" in spec.business_columns else "")
    return f"""
        WITH cleaned AS (
          SELECT b.LH_KEY_HASH, b.LH_BATCH_ID AS LH_BRONZE_BATCH_ID, b.LH_ROW_ID AS LH_BRONZE_ROW_ID,
                 b.LH_SOURCE_SYSTEM, b.LH_SRC_CHANGE_DTS, b.LH_DELTA_MS,
                 coalesce(b.LH_IS_DELETED, false) AS LH_IS_DELETED,
                 {_reasons_array(invalid)} AS _invalid,
                 {", ".join(cleaned)}
          FROM {source_view} b
        ),
        checked AS (
          SELECT c.*{"".join(", " + x for x in lookups)},
                 CASE WHEN c.LH_IS_DELETED THEN {_reasons_array(key_check)}
                      ELSE concat({_reasons_array(key_check)}, c._invalid, {_reasons_array(rules + parent_checks)})
                 END AS _reasons
          FROM cleaned c
          {chr(10).join(joins)}
        ),
        derived AS (
          SELECT *{"".join(", " + x for x in derived)} FROM checked
        )
        SELECT LH_KEY_HASH, LH_BRONZE_BATCH_ID, LH_BRONZE_ROW_ID, LH_SOURCE_SYSTEM, LH_SRC_CHANGE_DTS, LH_DELTA_MS,
               LH_IS_DELETED, {active} AS LH_IS_ACTIVE,
               md5(concat_ws('||', {hashed})) AS LH_ROW_HASH,
               CAST({int(batch_id)} AS INT) AS LH_BATCH_ID, _reasons, {business}
        FROM derived
    """


def classify_sql(source_view: str, target_table: str) -> str:
    """Good rows vs the current silver row of the key: NEW | CHANGED | TOUCH (tracking only) | SAME."""
    return f"""
        SELECT s.*, t.LH_SK AS _t_sk, t.LH_VERSION AS _t_version, t.LH_EFFECTIVE_FROM AS _t_from,
               t.LH_IS_DELETED AS _t_deleted, t.LH_CREATED_DTS AS _t_created,
               CASE WHEN t.LH_KEY_HASH IS NULL THEN 'NEW'
                    WHEN t.LH_ROW_HASH <> s.LH_ROW_HASH THEN 'CHANGED'
                    WHEN s.LH_BRONZE_BATCH_ID > t.LH_BRONZE_BATCH_ID THEN 'TOUCH'
                    ELSE 'SAME' END AS _action
        FROM {source_view} s
        LEFT JOIN (SELECT * FROM {target_table} WHERE LH_IS_CURRENT) t ON t.LH_KEY_HASH = s.LH_KEY_HASH
    """


def final_rows(cls: "DataFrame", *, scd_type: int, sk_offset: int, business_columns: list[str]) -> "DataFrame":
    """Classified rows -> the silver layout (LH columns + business columns) + _action."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    new_sk = (cls["_action"] == "NEW") | ((cls["_action"] == "CHANGED") & F.lit(scd_type == 2))
    numbered = cls.withColumn("_n", F.when(new_sk, F.row_number().over(
        Window.partitionBy(new_sk).orderBy("LH_BRONZE_ROW_ID"))))
    change_ts = F.coalesce(F.timestamp_millis(F.col("LH_DELTA_MS")), F.current_timestamp())
    eff_from = F.when(F.col("_action") == "NEW", F.to_timestamp(F.lit(LOW_DATE))).otherwise(
        F.greatest(change_ts, F.col("_t_from") + F.expr("INTERVAL 1 MILLISECOND")))
    op = (F.when(F.col("LH_IS_DELETED"), "DELETE")
           .when((F.col("_action") == "NEW") | F.coalesce(F.col("_t_deleted"), F.lit(False)), "INSERT")
           .otherwise("UPDATE"))
    return numbered.select(
        F.when(new_sk, F.col("_n") + F.lit(int(sk_offset))).otherwise(F.col("_t_sk")).cast("bigint").alias("LH_SK"),
        "LH_KEY_HASH", "LH_ROW_HASH",
        (F.coalesce(F.col("_t_version"), F.lit(0)) + 1).cast("int").alias("LH_VERSION"),
        eff_from.alias("LH_EFFECTIVE_FROM"),
        F.to_timestamp(F.lit(HIGH_DATE)).alias("LH_EFFECTIVE_TO"),
        F.lit(True).alias("LH_IS_CURRENT"),
        "LH_IS_DELETED", "LH_IS_ACTIVE", op.alias("LH_OPERATION_CHANGE"),
        "LH_BATCH_ID", "LH_BRONZE_BATCH_ID", "LH_BRONZE_ROW_ID", "LH_SOURCE_SYSTEM", "LH_SRC_CHANGE_DTS",
        F.coalesce(F.col("_t_created"), F.current_timestamp()).alias("LH_CREATED_DTS"),
        F.current_timestamp().alias("LH_UPDATED_DTS"),
        *[F.col(_q(c)) for c in business_columns],
        "_action",
    )


def merge_sql(target_table: str, source_view: str, *, scd_type: int, business_columns: list[str]) -> str:
    """The MERGE of the final rows into silver (SCD1: update in place; SCD2: close the version + insert the new)."""
    all_cols = LH_SILVER_COLUMN_NAMES + business_columns
    insert = (f"INSERT ({', '.join(_q(c) for c in all_cols)}) "
              f"VALUES ({', '.join('s.' + _q(c) for c in all_cols)})")
    touched = list(TRACKING_COLUMNS) + [c for c in NOT_HASHED if c in business_columns]
    touch = ", ".join([f"t.{_q(c)} = s.{_q(c)}" for c in touched]
                      + ["t.LH_BATCH_ID = s.LH_BATCH_ID", "t.LH_UPDATED_DTS = current_timestamp()"])
    if scd_type == 2:
        return f"""
            MERGE INTO {target_table} AS t
            USING (
              SELECT LH_KEY_HASH AS _mk, * FROM {source_view} WHERE _action IN ('CHANGED', 'TOUCH')
              UNION ALL
              SELECT CAST(NULL AS STRING) AS _mk, * FROM {source_view} WHERE _action IN ('NEW', 'CHANGED')
            ) AS s
            ON t.LH_KEY_HASH = s._mk AND t.LH_IS_CURRENT
            WHEN MATCHED AND s._action = 'CHANGED' THEN UPDATE SET
              t.LH_IS_CURRENT = false, t.LH_EFFECTIVE_TO = s.LH_EFFECTIVE_FROM,
              t.LH_BATCH_ID = s.LH_BATCH_ID, t.LH_UPDATED_DTS = current_timestamp()
            WHEN MATCHED AND s._action = 'TOUCH' THEN UPDATE SET {touch}
            WHEN NOT MATCHED AND s._mk IS NULL THEN {insert}
        """
    update_all = ", ".join(f"t.{_q(c)} = s.{_q(c)}" for c in all_cols if c not in ("LH_SK", "LH_CREATED_DTS"))
    return f"""
        MERGE INTO {target_table} AS t
        USING (SELECT * FROM {source_view} WHERE _action IN ('NEW', 'CHANGED', 'TOUCH')) AS s
        ON t.LH_KEY_HASH = s.LH_KEY_HASH
        WHEN MATCHED AND s._action = 'CHANGED' THEN UPDATE SET {update_all}
        WHEN MATCHED AND s._action = 'TOUCH' THEN UPDATE SET {touch}
        WHEN NOT MATCHED AND s._action = 'NEW' THEN {insert}
    """


def quarantine_merge_sql(quarantine_table: str, source_view: str) -> str:
    """Rejected rows -> metadata.silver_quarantine: one open entry per key; attempts + 1 for the same bronze version,
    back to 1 for a newer one; EXHAUSTED from MAX_ATTEMPTS on (it is still retried every run)."""
    attempts = "CASE WHEN s.bronze_batch_id > t.bronze_batch_id THEN 1 ELSE t.attempts + 1 END"
    return f"""
        MERGE INTO {quarantine_table} AS t
        USING {source_view} AS s
        ON t.object_name = s.object_name AND t.LH_KEY_HASH = s.LH_KEY_HASH AND t.status <> 'RESOLVED'
        WHEN MATCHED THEN UPDATE SET
          t.attempts = {attempts},
          t.status = CASE WHEN {attempts} >= {MAX_ATTEMPTS} THEN 'EXHAUSTED' ELSE 'OPEN' END,
          t.reasons = s.reasons, t.record = s.record, t.bronze_batch_id = s.bronze_batch_id,
          t.bronze_row_id = s.bronze_row_id, t.last_run_id = s.run_id, t.last_attempt_dts = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (quarantine_id, object_name, layer, target_table, business_key, LH_KEY_HASH,
          bronze_batch_id, bronze_row_id, reasons, record, status, attempts, first_seen_dts, last_attempt_dts,
          resolved_dts, last_run_id, resolved_run_id, resolved_batch_id)
        VALUES (uuid(), s.object_name, 'SILVER', s.target_table, s.business_key, s.LH_KEY_HASH, s.bronze_batch_id,
          s.bronze_row_id, s.reasons, s.record, 'OPEN', 1, current_timestamp(), current_timestamp(), NULL, s.run_id,
          NULL, NULL)
    """


def silver_watermark(spark: "SparkSession", cfg: FrameworkConfig, object_id: int, target_table: str) -> int:
    """The last bronze LH_BATCH_ID loaded into silver (0 = start from the first batch; also for an empty table)."""
    if spark.table(target_table).limit(1).count() == 0:
        return 0
    return int(get_state(spark, cfg, object_id, Layer.SILVER).get("watermark") or 0)


def start_silver_reload(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig) -> None:
    """SILVER row last_execution_status = RELOAD: empty the table, drop its quarantine entries, watermark 0."""
    spark.sql(f"TRUNCATE TABLE {obj.target_table}")
    spark.sql(f"DELETE FROM {cfg.table('silver_quarantine')} WHERE object_name = :o", args={"o": obj.object_name})
    spark.sql(f"""UPDATE {cfg.table('object_state')} SET watermark = 0, delta_column = :col,
                  updated_at = current_timestamp() WHERE object_id = :object_id AND layer = 'SILVER'""",
              args={"col": SILVER_DELTA_COLUMN, "object_id": obj.object_id})
    print(f"RELOAD {obj.object_name}: {obj.target_table} emptied, quarantine cleared, silver watermark 0")


def _check_columns(spark: "SparkSession", target_table: str, spec: SilverSpec) -> None:
    expected = LH_SILVER_COLUMN_NAMES + spec.business_columns
    actual = spark.table(target_table).columns
    missing = [c for c in expected if c not in actual]
    if missing:
        types = dict(spec.column_types)
        add = ", ".join(f"{c} {types.get(c, 'STRING')}" for c in missing)
        raise ValueError(f"Column(s) {missing} of the spec are not in {target_table}. Add them to its DDL script "
                         f"and run: ALTER TABLE {target_table} ADD COLUMNS ({add})")


def get_increment_silver(spark: "SparkSession", *, object_name: str, spec: SilverSpec, cfg: FrameworkConfig,
                         ctx: RunContext) -> list[dict]:
    """Retry the quarantine, then load every bronze batch after the silver watermark. One dict per pass."""
    from pyspark.sql import functions as F

    obj = get_object(spark, cfg, object_name, Layer.SILVER)
    bronze_table, target, key = obj.source_location, obj.target_table, obj.business_key_columns
    scd_type = int(obj.scd_type or 1)
    if (obj.delta_column or "").upper() != SILVER_DELTA_COLUMN:
        raise ValueError(f"object_config SILVER delta_column for '{object_name}' must be {SILVER_DELTA_COLUMN}")
    if scd_type not in (1, 2):
        raise ValueError(f"object_config SILVER scd_type for '{object_name}' must be 1 or 2, not {obj.scd_type}")
    for t in (bronze_table, target, cfg.table("silver_quarantine")):
        if not spark.catalog.tableExists(t):
            raise ValueError(f"{t} does not exist - run its DDL script once in the SQL Editor")
    _check_columns(spark, target, spec)
    parent_tables = {p: get_object(spark, cfg, p, Layer.SILVER).target_table
                     for p in {x[1] for x in spec.parents} | {x[0] for x in spec.enrich}}

    if obj.wants_reload:
        start_silver_reload(spark, cfg, obj)
    watermark = silver_watermark(spark, cfg, obj.object_id, target)
    bronze = spark.table(bronze_table)
    batches = [int(r["b"]) for r in bronze.where(F.col("LH_BATCH_ID") > F.lit(watermark))
               .select(F.col("LH_BATCH_ID").alias("b")).distinct().orderBy("b").collect()]
    waiting = (spark.table(cfg.table("silver_quarantine"))
               .where((F.col("object_name") == object_name) & (F.col("status") != "RESOLVED"))
               .select("LH_KEY_HASH").distinct())
    retry_rows = (bronze.where(F.col("LH_BATCH_ID") <= F.lit(watermark))
                  .join(waiting, "LH_KEY_HASH", "left_semi"))
    n_retry = retry_rows.count()
    print(f"{object_name}: {bronze_table} -> {target} (SCD{scd_type}); silver watermark = bronze batch {watermark}; "
          f"{n_retry} quarantined row(s) to retry; {len(batches)} bronze batch(es) to load: {batches}")
    passes = ([("retry", retry_rows)] if n_retry else []) + \
             [(b, bronze.where(F.col("LH_BATCH_ID") == F.lit(b))) for b in batches]
    if not passes:
        return []
    silver_batch = allocate_batch(spark, cfg, ctx).batch_id       # one batch id per silver run (batch_log)
    run_ctx = ctx.with_batch(silver_batch)
    results = []
    for label, rows in passes:
        with ExecutionLogger(spark, cfg, run_ctx, obj, Layer.SILVER) as ex:
            try:
                result = _load_pass(spark, cfg, obj, spec, rows, key=key, target=target, scd_type=scd_type,
                                    parent_tables=parent_tables, batch_id=silver_batch, run_id=str(ctx.run_id))
                ex.counts.inserted, ex.counts.updated, ex.counts.deleted = (
                    result["inserted"], result["updated"], result["deleted"])
            except Exception as e:
                mark_failure(spark, cfg, obj.object_id, Layer.SILVER)
                e.execution_error_id = log_error(
                    spark, cfg, run_ctx, error_type=ErrorType.RUNTIME, error_code=type(e).__name__,
                    error_message=f"{type(e).__name__}: {e} (pass {label})", severity=Severity.CRITICAL,
                    execution_id=ex.execution_id, object_id=obj.object_id, object_name=object_name,
                    layer=Layer.SILVER)
                raise
        if label != "retry":
            mark_success(spark, cfg, obj.object_id, Layer.SILVER, ctx.run_id, None, watermark=label,
                         delta_column=SILVER_DELTA_COLUMN)
        result.update(pass_=label, silver_batch=silver_batch, execution_id=ex.execution_id,
                      watermark=label if label != "retry" else watermark)
        print(f"  {'quarantine retry' if label == 'retry' else f'bronze batch {label}'}: {result['rows']} row(s) -> "
              f"inserted {result['inserted']}, updated {result['updated']}, deleted {result['deleted']}, "
              f"unchanged {result['unchanged']}, quarantined {result['quarantined']}, healed {result['healed']}")
        results.append(result)
    return results


def _load_pass(spark: "SparkSession", cfg: FrameworkConfig, obj: ObjectConfig, spec: SilverSpec, rows: "DataFrame",
               *, key: list[str], target: str, scd_type: int, parent_tables: dict[str, str], batch_id: int,
               run_id: str) -> dict:
    from pyspark.sql import functions as F

    name = obj.object_name
    v_in, v_out, v_good, v_final, v_bad = (f"_silver_{x}_{name}" for x in ("in", "out", "good", "final", "bad"))
    rows.createOrReplaceTempView(v_in)
    out = spark.sql(transform_sql(v_in, spec, key, parent_tables, batch_id)).cache()
    out.createOrReplaceTempView(v_out)
    n_rows = out.count()
    good = out.where(F.size("_reasons") == 0).drop("_reasons")
    bad = out.where(F.size("_reasons") > 0)
    n_bad = bad.count()

    # 4. rejected rows -> quarantine
    if n_bad:
        raw_cols = [c for c in rows.columns if not c.startswith("LH_")]
        bad_src = (bad.join(rows.select("LH_KEY_HASH", F.to_json(F.struct(*[F.col(_q(c)) for c in raw_cols]))
                                         .alias("record")), "LH_KEY_HASH")
                   .select(F.lit(name).alias("object_name"), F.lit(target).alias("target_table"),
                           F.concat_ws("|", *[F.col(_q(k)).cast("string") for k in key]).alias("business_key"),
                           "LH_KEY_HASH", F.col("LH_BRONZE_BATCH_ID").alias("bronze_batch_id"),
                           F.col("LH_BRONZE_ROW_ID").alias("bronze_row_id"),
                           F.array_join("_reasons", "; ").alias("reasons"), "record",
                           F.lit(run_id).alias("run_id")))
        bad_src.createOrReplaceTempView(v_bad)
        spark.sql(quarantine_merge_sql(cfg.table("silver_quarantine"), v_bad))

    # 5. good rows -> silver (SCD1 / SCD2)
    good.createOrReplaceTempView(v_good)
    cls = spark.sql(classify_sql(v_good, target))
    sk_offset = int(spark.table(target).agg(F.coalesce(F.max("LH_SK"), F.lit(0))).first()[0])
    final = final_rows(cls, scd_type=scd_type, sk_offset=sk_offset, business_columns=spec.business_columns).cache()
    final.createOrReplaceTempView(v_final)
    counts = {r["a"]: int(r["n"]) for r in final.groupBy(
        F.when(F.col("_action").isin("NEW", "CHANGED") & (F.col("LH_OPERATION_CHANGE") == "DELETE"), "deleted")
         .when(F.col("_action") == "NEW", "inserted").when(F.col("_action") == "CHANGED", "updated")
         .when(F.col("_action") == "TOUCH", "touched").otherwise("unchanged").alias("a")).count()
        .withColumnRenamed("count", "n").collect()}
    spark.sql(merge_sql(target, v_final, scd_type=scd_type, business_columns=spec.business_columns))

    # loaded keys fix their quarantine entries
    healed = 0
    if spark.table(cfg.table("silver_quarantine")).where(
            (F.col("object_name") == name) & (F.col("status") != "RESOLVED")).limit(1).count():
        q = spark.table(cfg.table("silver_quarantine"))
        healed = (q.where((F.col("object_name") == name) & (F.col("status") != "RESOLVED"))
                  .join(good.select("LH_KEY_HASH"), "LH_KEY_HASH", "left_semi").count())
        if healed:
            spark.sql(f"""
                MERGE INTO {cfg.table('silver_quarantine')} AS t
                USING (SELECT DISTINCT LH_KEY_HASH FROM {v_good}) AS s
                ON t.object_name = :o AND t.status <> 'RESOLVED' AND t.LH_KEY_HASH = s.LH_KEY_HASH
                WHEN MATCHED THEN UPDATE SET t.status = 'RESOLVED', t.resolved_dts = current_timestamp(),
                  t.resolved_run_id = :run_id, t.resolved_batch_id = :batch_id
            """, args={"o": name, "run_id": run_id, "batch_id": int(batch_id)})
    out.unpersist()
    final.unpersist()
    for v in (v_in, v_out, v_good, v_final, v_bad):
        spark.catalog.dropTempView(v)
    return {"rows": n_rows, "inserted": counts.get("inserted", 0), "updated": counts.get("updated", 0),
            "deleted": counts.get("deleted", 0), "touched": counts.get("touched", 0),
            "unchanged": counts.get("unchanged", 0), "quarantined": n_bad, "healed": healed}
