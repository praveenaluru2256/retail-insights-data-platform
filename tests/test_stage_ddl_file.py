"""sql/stage/01_create_stage_tables.sql must match what the framework deploys."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _generator():
    spec = importlib.util.spec_from_file_location("generate_stage_ddl", ROOT / "scripts" / "generate_stage_ddl.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_stage_ddl_file_is_up_to_date(tmp_path):
    from data_generator.generate import generate
    from data_generator.settings import GeneratorSettings

    from data_generator.delivery import materialise_landing

    generate(GeneratorSettings(n_customers=80, n_products=30, n_stores=4, n_suppliers=6, n_promotions=5,
                               n_history_orders=150, incremental_days=2), tmp_path / "gen")
    expected = _generator().render(str(materialise_landing(tmp_path / "gen", tmp_path / "landing", include_bad=False)))
    actual = (ROOT / "sql" / "stage" / "01_create_stage_tables.sql").read_text()
    assert actual == expected, "Run: python scripts/generate_stage_ddl.py --landing-root <generated data>"


def test_stage_ddl_file_covers_every_seeded_object():
    sql = (ROOT / "sql" / "stage" / "01_create_stage_tables.sql").read_text()
    for table in ["stage_sap_ariba.suppliers", "stage_workday.stores", "stage_salesforce_mc.promotions",
                  "stage_sap_s4hana.products", "stage_salesforce.customers", "stage_oracle_xstore.orders",
                  "stage_oracle_xstore.order_items", "stage_adyen.payments", "stage_oracle_xstore.returns",
                  "stage_manhattan_wms.inventory"]:
        assert f"CREATE TABLE IF NOT EXISTS retail_insights.{table} (" in sql
    assert sql.count("CREATE TABLE IF NOT EXISTS") == 10
    assert "`cdc_op`" not in sql and "`cdc_ts`" not in sql and "`updated_at`" not in sql
    assert sql.count("`LH_BATCH_ID` INT") == 10


def test_setup_ddl_creates_every_stage_schema():
    setup = (ROOT / "sql" / "setup" / "01_create_catalog_schemas.sql").read_text()
    stage = (ROOT / "sql" / "stage" / "01_create_stage_tables.sql").read_text()
    import re
    used = set(re.findall(r"retail_insights\.(stage_[a-z0-9_]+)\.", stage))
    created = set(re.findall(r"CREATE SCHEMA IF NOT EXISTS retail_insights\.(stage_[a-z0-9_]+)", setup))
    assert used == created and len(used) == 8


def test_batch_log_ddl_same_in_sql_and_python():
    import re
    from retail_insights.framework.batch import BATCH_LOG_DDL
    sql = (ROOT / "sql" / "metadata" / "01_create_metadata_tables.sql").read_text()
    block = sql[sql.index("metadata.batch_log ("):]
    cols = lambda text: re.findall(r"^\s+([a-z_]+)\s+(INT|STRING|TIMESTAMP)\b", text, re.M)
    assert cols(block) == cols(BATCH_LOG_DDL)
    comments = lambda text: re.findall(r"COMMENT '([^']*)'", text)
    assert comments(block)[:6] == comments(BATCH_LOG_DDL)[:6]


def test_execution_log_batch_id_matches_upgrade_column():
    from retail_insights.framework.schema_evolution import EXECUTION_LOG_V2_COLUMNS
    sql = (ROOT / "sql" / "metadata" / "01_create_metadata_tables.sql").read_text()
    c = EXECUTION_LOG_V2_COLUMNS[0]
    assert f"COMMENT '{c.comment}'" in sql and c.name == "batch_id"


def test_object_config_upgrade_columns_match_ddl():
    from retail_insights.framework.schema_evolution import OBJECT_CONFIG_V2_COLUMNS
    sql = (ROOT / "sql" / "metadata" / "01_create_metadata_tables.sql").read_text()
    for c in OBJECT_CONFIG_V2_COLUMNS:
        assert f"COMMENT '{c.comment}'" in sql, c.name
