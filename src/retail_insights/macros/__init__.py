"""Macros: reusable functions that the per-table models call (the dbt "macros" of this project).

    stage   get_increment_stage(spark, "<table>", ...)   one Stage table from the landing volume
"""

from .stage import (
    StageModelResult, create_stage_table, ddl_path, get_increment_stage, get_object, model_path,
    prepare_stage_metadata, reject_unrecognised_files, results_dataframe,
)

__all__ = [
    "StageModelResult", "create_stage_table", "ddl_path", "get_increment_stage", "get_object", "model_path",
    "prepare_stage_metadata", "reject_unrecognised_files", "results_dataframe",
]
