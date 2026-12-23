"""Phase 4.1: stage design (LH columns, delivery modes, stage DDL, column discovery)."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from data_generator.generate import generate
from data_generator.settings import ENTITY_FORMATS, GeneratorSettings
from retail_insights.framework import FrameworkConfig, ObjectConfig, ensure_columns, resolve_delivery_mode
from retail_insights.framework.schema_evolution import OBJECT_CONFIG_V2_COLUMNS, ColumnSpec, missing_columns
from retail_insights.framework.stage import (
    LH_STAGE_COLUMN_NAMES, DeliveryMode, discover_business_columns, stage_table_spec,
)

EXPECTED_LH = ["LH_ROW_ID", "LH_BATCH_ID", "LH_SOURCE_ROW_NUM", "LH_SOURCE_SYSTEM", "LH_SOURCE_FILE_NAME",
               "LH_SRC_CHANGE_DTS", "LH_DELETE_FLAG", "LH_DELIVERY_MODE", "LH_SOURCE_FILE_PATH", "LH_LOAD_DATE",
               "LH_LOADED_DTS"]


def test_seed_assigns_a_system_of_record_per_object():
    seed = (Path(__file__).resolve().parents[1] / "sql/metadata/02_seed_object_config.sql").read_text()
    for name, system in [("customers", "SALESFORCE"), ("stores", "WORKDAY"), ("products", "SAP_S4HANA"),
                         ("suppliers", "SAP_ARIBA"), ("orders", "ORACLE_XSTORE"), ("payments", "ADYEN"),
                         ("inventory", "MANHATTAN_WMS"), ("promotions", "SALESFORCE_MC")]:
        assert f"'{name}',".ljust(15) in seed.replace("  ", " ") or f"'{name}'" in seed
        assert any(f"'{name}'" in line and f"'{system}'" in line for line in seed.splitlines()), name
    # one delivery mode per table, stage table in the system-of-record schema
    rows = [l for l in seed.splitlines() if l.strip().startswith("(") and "'cdc_ts'" in l]
    assert len(rows) == 10 and all("'INCREMENTAL'," in l for l in rows)
    # excluded_columns: only customers drops a source column (loyalty_tier, ADR-021)
    excluded = {l.split("'")[1]: l.rstrip(",").rsplit("'INCREMENTAL',", 1)[1].strip(" )") for l in rows}
    assert excluded.pop("customers") == "array('loyalty_tier'" and set(excluded.values()) == {"NULL"}
    assert "concat('stage_', lower(s.source_system), '.', s.object_name)" in seed


def obj(name: str, **kw) -> ObjectConfig:
    fmt = ENTITY_FORMATS[name]
    from data_generator.settings import ENTITY_SYSTEMS
    base = dict(object_id=1, object_name=name, source_system=ENTITY_SYSTEMS[name].upper(), source_format=fmt,
                landing_subpath=f"raw/{ENTITY_SYSTEMS[name]}", file_name_regex=rf"^{name}\.{fmt}$",
                primary_keys=["id"], bronze_table=f"bronze.{name}", silver_table=f"silver.{name}",
                load_order=10, is_active=True, max_retries=0, retry_delay_seconds=0,
                notify_on_failure=False, dq_enabled=True)
    base.update(kw)
    return ObjectConfig(**base)


@pytest.fixture(scope="module")
def landing(tmp_path_factory) -> FrameworkConfig:
    from data_generator.delivery import materialise_landing
    gen, root = tmp_path_factory.mktemp("gen"), tmp_path_factory.mktemp("landing")
    s = GeneratorSettings(n_customers=150, n_products=40, n_stores=5, n_suppliers=8, n_promotions=6,
                          n_history_orders=300, incremental_days=3)
    generate(s, gen)
    materialise_landing(gen, root)        # archive/<system>/YYYY/MM/DD/... + error/ (bad files)
    return FrameworkConfig(landing_root=str(root))


def test_lh_columns_are_exactly_the_agreed_set_in_order():
    assert LH_STAGE_COLUMN_NAMES == EXPECTED_LH


@pytest.mark.parametrize("mode", ["INCREMENTAL", "incremental", "CDC", "delta", None])
def test_delivery_mode_is_always_incremental(mode):
    assert resolve_delivery_mode(obj("customers", delivery_mode=mode), "incremental") == "INCREMENTAL"


@pytest.mark.parametrize("mode", ["FULL_SNAPSHOT", "FULL", "snapshot"])
def test_full_delivery_modes_are_no_longer_supported(mode):
    with pytest.raises(ValueError, match="unsupported delivery_mode"):
        resolve_delivery_mode(obj("stores", delivery_mode=mode), "incremental")


def test_only_incremental_load_type_is_loaded():
    with pytest.raises(ValueError, match="only load_type=incremental"):
        resolve_delivery_mode(obj("stores"), "full")


@pytest.mark.parametrize("system,schema", [
    ("SALESFORCE", "stage_salesforce"), ("SALESFORCE_MC", "stage_salesforce_mc"),
    ("SAP_S4HANA", "stage_sap_s4hana"), ("ORACLE_XSTORE", "stage_oracle_xstore"),
    ("Manhattan WMS", "stage_manhattan_wms"), (None, "stage_unknown"),
])
def test_stage_schema_per_system_of_record(system, schema):
    from retail_insights.framework import stage_schema_name
    assert stage_schema_name(system) == schema


def test_lh_columns_are_typed_as_agreed():
    from retail_insights.framework.stage import LH_STAGE_COLUMNS
    types = {c.name: c.data_type for c in LH_STAGE_COLUMNS}
    assert types["LH_ROW_ID"] == types["LH_SOURCE_ROW_NUM"] == "BIGINT"
    assert types["LH_DELETE_FLAG"] == "BOOLEAN"
    assert types["LH_BATCH_ID"] == "INT"
    assert types["LH_SRC_CHANGE_DTS"] == types["LH_LOADED_DTS"] == "TIMESTAMP"


def test_unknown_delivery_mode_is_rejected():
    with pytest.raises(ValueError):
        resolve_delivery_mode(obj("customers", delivery_mode="STREAMING"), "incremental")


def test_object_config_defaults_for_rows_written_before_phase_4():
    row = dict(obj("orders").__dict__, delivery_mode=None, stage_table=None, change_ts_columns=None)
    o = ObjectConfig.from_row(row)
    assert (o.delivery_mode, o.stage_table, o.change_ts_columns) == \
        ("INCREMENTAL", "stage_oracle_xstore.orders", ["cdc_ts", "updated_at"])


@pytest.mark.parametrize("name", sorted(ENTITY_FORMATS))
def test_business_columns_discovered_in_source_order_including_cdc_columns(landing, name):
    cols = discover_business_columns(landing, obj(name))
    assert cols[0].endswith("_id") or name == "inventory"
    assert "created_at" in cols and "updated_at" in cols
    assert cols[-2:] == ["cdc_op", "cdc_ts"]          # only in incremental files -> appended after full-load columns
    assert len(cols) == len(set(cols))
    assert not any(c.startswith("lh_") for c in cols)


def test_orders_csv_in_the_same_system_folder_does_not_change_parquet_schema(landing):
    """orders.csv (wrong format, bad file) and returns.json share oracle_xstore/ - only orders.parquet counts."""
    cols = discover_business_columns(landing, obj("orders"))
    assert cols[:3] == ["order_id", "customer_id", "store_id"]


def test_stage_ddl_has_lh_columns_first_then_business_columns(landing):
    cust = obj("customers", source_system="SALESFORCE", stage_table="stage_salesforce.customers")
    spec = stage_table_spec(landing, cust)
    assert spec.table == "retail_insights.stage_salesforce.customers"
    assert spec.all_columns[:11] == EXPECTED_LH
    assert spec.all_columns[11] == "CUSTOMER_ID"
    assert all(c == c.upper() for c in spec.all_columns)          # every header UPPER CASE
    ddl = spec.create_ddl(cust)
    assert ddl.startswith("CREATE TABLE IF NOT EXISTS retail_insights.stage_salesforce.customers (")
    assert "'retail_insights.delivery_mode' = 'INCREMENTAL'" in ddl
    # business column standard
    biz = spec.business_columns
    assert not {"UPDATED_AT", "CDC_OP", "CDC_TS"} & set(biz)
    assert biz.index("SYSTEMMODIFIEDDATE") + 1 == biz.index("LASTMODIFIEDDATE")
    assert "`SYSTEMMODIFIEDDATE` STRING" in ddl and "`LASTMODIFIEDDATE` STRING" in ddl
    assert "`CUSTOMER_ID` STRING" in ddl and "`ZIP_CODE` STRING" in ddl
    assert "`LH_LOAD_DATE` DATE" in ddl and "`LH_SOURCE_FILE_PATH` STRING" in ddl and "LH_LOAD_TYPE" not in ddl
    assert "`LH_SRC_CHANGE_DTS` TIMESTAMP" in ddl and "`LH_DELETE_FLAG` BOOLEAN" in ddl
    assert "`LH_ROW_ID` BIGINT" in ddl
    assert ddl.index("`LH_LOAD_DATE`") < ddl.index("`LH_LOADED_DTS`") < ddl.index("`CUSTOMER_ID`")
    assert "'retail_insights.layer' = 'stage'" in ddl


def test_missing_columns_is_case_insensitive():
    wanted = [ColumnSpec("Delivery_Mode", "STRING"), ColumnSpec("stage_table", "STRING")]
    assert [c.name for c in missing_columns(["delivery_mode"], wanted)] == ["stage_table"]


class _FakeTable:
    def __init__(self, columns): self.columns = columns


class _FakeSpark:
    def __init__(self, columns):
        self._cols, self.sqls = columns, []

    def table(self, name): return _FakeTable(self._cols)

    def sql(self, s, args=None): self.sqls.append(s)


def test_ensure_columns_adds_only_missing_columns_once():
    spark = _FakeSpark(["object_id", "object_name"])
    assert ensure_columns(spark, "t", OBJECT_CONFIG_V2_COLUMNS) == ["delivery_mode", "stage_table", "change_ts_columns",
                                                                    "excluded_columns"]
    assert spark.sqls[0].startswith("ALTER TABLE t ADD COLUMNS (`delivery_mode` STRING COMMENT")
    spark2 = _FakeSpark(["delivery_mode", "stage_table", "change_ts_columns", "excluded_columns"])
    assert ensure_columns(spark2, "t", OBJECT_CONFIG_V2_COLUMNS) == [] and spark2.sqls == []


def test_ddl_and_migration_define_the_same_new_columns():
    ddl = (Path(__file__).resolve().parents[1] / "sql/metadata/01_create_metadata_tables.sql").read_text()
    for c in OBJECT_CONFIG_V2_COLUMNS:
        assert f"{c.name}" in ddl and c.data_type in ddl


def test_lh_source_file_name_and_loaded_dts_definitions():
    from retail_insights.framework.stage import LH_STAGE_COLUMNS
    d = {c.name: c.comment for c in LH_STAGE_COLUMNS}
    assert "customers, products, orders" in d["LH_SOURCE_FILE_NAME"]
    assert "Current timestamp" in d["LH_LOADED_DTS"]


class _DescSpark(_FakeSpark):
    def __init__(self, comments):
        super().__init__([])
        self._comments = comments

    def sql(self, s, args=None):
        self.sqls.append(s)
        if s.startswith("DESCRIBE"):
            rows = [{"col_name": k, "comment": v} for k, v in self._comments.items()]
            return type("R", (), {"collect": lambda _self: rows})()


def test_sync_column_comments_only_alters_changed_comments():
    from retail_insights.framework.schema_evolution import sync_column_comments
    from retail_insights.framework.stage import LH_STAGE_COLUMNS
    spark = _DescSpark({"LH_ROW_ID": LH_STAGE_COLUMNS[0].comment, "LH_BATCH_ID": "old"})
    assert sync_column_comments(spark, "t", LH_STAGE_COLUMNS[:2]) == ["LH_BATCH_ID"]
    assert spark.sqls[-1].startswith("ALTER TABLE t ALTER COLUMN `LH_BATCH_ID` COMMENT")


@pytest.mark.parametrize("source,expected", [
    (["id", "name", "created_at", "updated_at", "cdc_op", "cdc_ts"],
     ["ID", "NAME", "CREATED_AT", "SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE"]),
    (["id", "updated_at", "status"], ["ID", "SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE", "STATUS"]),
    (["id", "cdc_ts"], ["ID", "SYSTEMMODIFIEDDATE"]),
    (["id", "name"], ["ID", "NAME"]),
    (["Id", "Updated_At", "CDC_OP"], ["ID", "SYSTEMMODIFIEDDATE", "LASTMODIFIEDDATE"]),   # any source case
])
def test_stage_business_column_standard(source, expected):
    from retail_insights.framework.stage import stage_business_columns
    assert stage_business_columns(source) == expected


@pytest.mark.parametrize("name", sorted(ENTITY_FORMATS))
def test_every_stage_table_follows_the_column_standard(landing, name):
    spec = stage_table_spec(landing, obj(name))
    biz = spec.business_columns
    assert not {"UPDATED_AT", "CDC_OP", "CDC_TS"} & set(biz)
    assert biz.index("SYSTEMMODIFIEDDATE") + 1 == biz.index("LASTMODIFIEDDATE")


def test_excluded_columns_are_dropped_from_the_stage_columns():
    from retail_insights.framework.stage import stage_business_columns

    src = ["customer_id", "Loyalty_Tier", "zip_code", "updated_at", "cdc_op", "cdc_ts"]
    assert stage_business_columns(src) == ["CUSTOMER_ID", "LOYALTY_TIER", "ZIP_CODE", "SYSTEMMODIFIEDDATE",
                                           "LASTMODIFIEDDATE"]
    assert stage_business_columns(src, ["loyalty_tier"]) == ["CUSTOMER_ID", "ZIP_CODE", "SYSTEMMODIFIEDDATE",
                                                             "LASTMODIFIEDDATE"]


def test_object_config_reads_excluded_columns_lower_case_and_null_as_empty():
    base = dict(obj("customers").__dict__)
    assert ObjectConfig.from_row(dict(base, excluded_columns=["LOYALTY_TIER"])).excluded_columns == ["loyalty_tier"]
    assert ObjectConfig.from_row(dict(base, excluded_columns=None)).excluded_columns == []
