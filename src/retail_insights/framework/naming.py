# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""UPPER CASE metadata: column names and the names / codes stored in the metadata tables.

Every metadata table (retail_insights.metadata.*) has UPPER CASE column names, and stores names and codes in
UPPER CASE: object names (PAYMENTS), table names (RETAIL_INSIGHTS.STAGE_ADYEN.PAYMENTS), rule ids and rule types
(PAYMENTS.NOT_NULL.PAYMENT_ID, NOT_NULL), task keys, error codes, layers, statuses and severities, and also file
paths (RAW/ADYEN), emails, messages, descriptions, reasons and samples.
Kept as they are: dq_rules EXPRESSION and ACCEPTED_VALUES (compared with the data and with file names) and
silver_quarantine RECORD (exact copy of the rejected row). Paths are read back in lower case (S3 and the volume
are case-sensitive).

Inside the code, object names and table names stay lower case (they name notebooks, files and folders):
    up()          a value written to metadata or compared with it
    lower_keys()  a metadata row read back (Spark Row keys follow the table's UPPER CASE column names)
    upper_names() a DataFrame appended to a metadata table
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame


def up(value: Any) -> Any:
    """UPPER CASE of a string (None and other types unchanged)."""
    return value.upper() if isinstance(value, str) else value


def lower_keys(row: dict[str, Any]) -> dict[str, Any]:
    """A metadata row as a dict with lower case keys (OBJECT_NAME -> object_name)."""
    return {k.lower(): v for k, v in row.items()}


def upper_names(df: "DataFrame", *value_columns: str) -> "DataFrame":
    """UPPER CASE column names; the listed (string) columns get UPPER CASE values too."""
    from pyspark.sql import functions as F

    wanted = {c.lower() for c in value_columns}
    return df.select(*[(F.upper(F.col(f"`{c}`")) if c.lower() in wanted else F.col(f"`{c}`")).alias(c.upper())
                       for c in df.columns])
