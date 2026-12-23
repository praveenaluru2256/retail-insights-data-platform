"""Column definitions (name, type, comment) - used to describe the stage LH columns."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    data_type: str
    comment: str = ""
