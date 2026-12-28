# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Convert a generated file to the delivered source layout = the stage table's business columns.

The simulator works with its internal columns (lower case, updated_at, cdc_op, cdc_ts). What the source systems
deliver - and what the stage tables hold as business columns - is:

    * every column UPPER CASE, in the same order
    * updated_at            -> LASTMODIFIEDDATE
    * IS_DELETED            = true for a record deleted in the source (cdc_op = D), else false;
                              placed right before SYSTEMMODIFIEDDATE
    * SYSTEMMODIFIEDDATE    = cdc_ts (else updated_at), placed right before LASTMODIFIEDDATE
    * cdc_op, cdc_ts        -> not delivered
    * loyalty_tier          -> not delivered (removed from the model, ADR-021)
    * deleted records       -> delivered once, as their last known image with IS_DELETED = true and
                               LASTMODIFIEDDATE = when they were deleted (bronze turns them into soft deletes)
    * no LH columns         -> those are added by Stage

File name: <object>_<YYYYMMDD>.<ext>, e.g. raw/salesforce/customers_20260113.csv.
Values are copied as written (CSV / JSON text untouched, Parquet types kept); IS_DELETED is "true" / "false"
(a boolean in JSON and Parquet).
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

IS_DELETED = "IS_DELETED"
SYSTEM_MODIFIED = "SYSTEMMODIFIEDDATE"
LAST_MODIFIED = "LASTMODIFIEDDATE"
NOT_DELIVERED = {"cdc_op", "cdc_ts", "loyalty_tier"}
RENAMES = {"updated_at": LAST_MODIFIED}
DERIVED = {IS_DELETED, SYSTEM_MODIFIED}          # computed per row, not copied from an internal column


def source_columns(columns: list[str]) -> list[tuple[str, str | None]]:
    """[(delivered name, internal column or None for a derived column)] in delivery order."""
    out: list[tuple[str, str | None]] = []
    for col in columns:
        if col in NOT_DELIVERED:
            continue
        name = RENAMES.get(col, col).upper()
        if name == LAST_MODIFIED:
            out += [(IS_DELETED, None), (SYSTEM_MODIFIED, None)]
        out.append((name, col))
    if not any(n == SYSTEM_MODIFIED for n, _ in out):
        out += [(IS_DELETED, None), (SYSTEM_MODIFIED, None)]
    return out


def dated_name(entity: str, fmt: str, stamp: str) -> str:
    return f"{entity}_{stamp}.{fmt}"


def _system_modified(row: dict) -> object:
    ts = row.get("cdc_ts")
    return ts if ts not in (None, "") else row.get("updated_at")


def _is_deleted(row: dict) -> bool:
    return str(row.get("cdc_op") or "").upper() == "D"


def _derived(name: str, row: dict) -> object:
    return _is_deleted(row) if name == IS_DELETED else _system_modified(row)


def convert_file(src: Path, dest: Path, fmt: str) -> tuple[int, int]:
    """Write src in the delivered layout to dest. Returns (rows written, of which deleted records)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "csv":
        with open(src, newline="", encoding="utf-8") as fi:
            reader = csv.DictReader(fi)
            cols = source_columns(reader.fieldnames or [])
            rows = list(reader)
        with open(dest, "w", newline="", encoding="utf-8") as fo:
            w = csv.writer(fo)
            w.writerow([n for n, _ in cols])
            for r in rows:
                w.writerow([(str(_is_deleted(r)).lower() if n == IS_DELETED else _system_modified(r))
                            if c is None else r[c] for n, c in cols])
        return len(rows), sum(_is_deleted(r) for r in rows)
    if fmt == "json":
        lines = [json.loads(line) for line in src.read_text(encoding="utf-8").splitlines() if line.strip()]
        cols = source_columns(list(lines[0].keys()) if lines else [])
        with open(dest, "w", encoding="utf-8") as fo:
            for r in lines:
                fo.write(json.dumps({n: (_derived(n, r) if c is None else r.get(c)) for n, c in cols},
                                    ensure_ascii=False) + "\n")
        return len(lines), sum(_is_deleted(r) for r in lines)
    if fmt == "parquet":
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        table = pq.read_table(src)
        if "cdc_op" in table.column_names:
            deleted = pc.fill_null(pc.equal(pc.utf8_upper(table["cdc_op"].cast(pa.string())), "D"), False)
        else:
            deleted = pa.array([False] * table.num_rows, type=pa.bool_())
        cols = source_columns(table.column_names)
        arrays = []
        for n, c in cols:
            if c is not None:
                arrays.append(table[c])
            elif n == IS_DELETED:
                arrays.append(deleted)
            elif "cdc_ts" in table.column_names and "updated_at" in table.column_names:
                arrays.append(pc.coalesce(table["cdc_ts"], table["updated_at"]))
            else:
                arrays.append(table["cdc_ts" if "cdc_ts" in table.column_names else "updated_at"])
        out = pa.table(arrays, names=[n for n, _ in cols])
        pq.write_table(out, dest)
        return out.num_rows, int(pc.sum(deleted).as_py() or 0)
    raise ValueError(f"Unsupported format: {fmt}")
