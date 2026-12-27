"""Macros: reusable functions the per-table notebooks call.

    stage   get_increment_stage(spark, df, object_name=..., target_table=...)   delta column = object_config
            delta_column_of(obj)          SYSTEMMODIFIEDDATE or LASTMODIFIEDDATE, from object_config.watermark_column
            archive_path / archive_file   move a loaded source file to archive/<system>/YYYY/MM/DD/
"""

from .stage import (DELTA_COLUMNS, archive_file, archive_path, current_watermark, delta_column_of,
                    get_increment_stage, get_object, to_stage_rows)

__all__ = ["DELTA_COLUMNS", "archive_file", "archive_path", "current_watermark", "delta_column_of",
           "get_increment_stage", "get_object", "to_stage_rows"]
