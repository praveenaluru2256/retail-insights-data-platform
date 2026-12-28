# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Macros: reusable functions the per-table notebooks call.

    stage   get_increment_stage(spark, df, object_name=..., target_table=...)   delta column = object_config
            delta_column_of(obj)          SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE, from object_config.delta_column
            archive_path / archive_file   move a loaded source file to archive/<system>/YYYY/MM/DD/
            set_last_execution            object_config last_run_id / last_execution_status of one layer's row
            start_reload / archived_files last_execution_status = RELOAD: empty the table, reload every archived file
    bronze  get_increment_bronze(spark, object_name=..., cfg=..., ctx=...)
            MERGE each new stage batch into bronze (one row per key, INSERT / UPDATE / soft DELETE)
    silver  get_increment_silver(spark, object_name=..., spec=SilverSpec(...), cfg=..., ctx=...)
            retry the quarantine, then type / clean / validate each new bronze batch and MERGE it (SCD1 / SCD2)
    gold    get_increment_gold(spark, object_name=..., build_sql=..., cfg=..., ctx=...)
            build a dimension or fact from the silver rows changed since its watermark and MERGE it
"""

from .bronze import (BRONZE_DELTA_COLUMN, LH_BRONZE_COLUMN_NAMES, LH_BRONZE_COLUMNS, bronze_watermark,
                     get_increment_bronze, merge_sql, migrate_bronze_watermark, stage_load_millis,
                     stage_versions)
from .gold import GOLD_DELTA_COLUMN, LH_GOLD_COLUMNS, get_increment_gold, gold_watermark
from .silver import (LH_SILVER_COLUMN_NAMES, LH_SILVER_COLUMNS, SILVER_DELTA_COLUMN, SilverSpec,
                     get_increment_silver, silver_watermark)
from .stage import (DELTA_COLUMNS, archive_file, archive_path, archived_files, current_watermark, delta_column_of,
                    get_increment_stage, get_object, set_last_execution, start_reload, to_stage_rows)

__all__ = ["DELTA_COLUMNS", "archive_file", "archive_path", "archived_files", "current_watermark", "delta_column_of",
           "get_increment_stage", "get_object", "set_last_execution", "start_reload", "to_stage_rows",
           "BRONZE_DELTA_COLUMN", "LH_BRONZE_COLUMNS", "LH_BRONZE_COLUMN_NAMES", "bronze_watermark", "migrate_bronze_watermark", "stage_load_millis",
           "get_increment_bronze", "merge_sql", "stage_versions",
           "SILVER_DELTA_COLUMN", "LH_SILVER_COLUMNS", "LH_SILVER_COLUMN_NAMES", "SilverSpec", "get_increment_silver",
           "silver_watermark",
           "GOLD_DELTA_COLUMN", "LH_GOLD_COLUMNS", "get_increment_gold", "gold_watermark"]
