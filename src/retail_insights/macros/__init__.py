"""Macros: reusable functions the per-table notebooks call.

    stage   get_increment_stage(spark, df, object_name=..., target_table=..., delta_column=...)
            archive_path / archive_file   move a loaded source file to archive/<system>/YYYY/MM/DD/
"""

from .stage import archive_file, archive_path, current_watermark, get_increment_stage, get_object, to_stage_rows

__all__ = ["archive_file", "archive_path", "current_watermark", "get_increment_stage", "get_object", "to_stage_rows"]
