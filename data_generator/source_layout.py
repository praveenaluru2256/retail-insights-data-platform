"""Convert a generated file to the delivered source layout = the stage table's business columns.

The simulator works with its internal columns (lower case, updated_at, cdc_op, cdc_ts). What the source systems
deliver - and what the stage tables hold as business columns - is:

    * every column UPPER CASE, in the same order
    * updated_at            -> LASTMODIFIEDDATE
    * SYSTEMMODIFIEDDATE    = cdc_ts (else updated_at), placed right before LASTMODIFIEDDATE
    * cdc_op, cdc_ts        -> not delivered
    * loyalty_tier          -> not delivered (removed from the model, ADR-021)
    * deleted records       -> not delivered (deletes are handled in a later layer, not in Stage)
    * no LH columns         -> those are added by Stage

File name: <object>_<YYYYMMDD>.<ext>, e.g. raw/salesforce/customers_20260113.csv.
Values are copied as written (CSV / JSON text untouched, Parquet types kept).
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

SYSTEM_MODIFIED = "SYSTEMMODIFIEDDATE"
LAST_MODIFIED = "LASTMODIFIEDDATE"
NOT_DELIVERED = {"cdc_op", "cdc_ts", "loyalty_tier"}
RENAMES = {"updated_at": LAST_MODIFIED}


def source_columns(columns: list[str]) -> list[tuple[str, str | None]]:
    """[(delivered name, internal column or None for SYSTEMMODIFIEDDATE)] in delivery order."""
    out: list[tuple[str, str | None]] = []
    for col in columns:
        if col in NOT_DELIVERED:
            continue
        name = RENAMES.get(col, col).upper()
        if name == LAST_MODIFIED:
            out.append((SYSTEM_MODIFIED, None))
        out.append((name, col))
    if not any(n == SYSTEM_MODIFIED for n, _ in out):
        out.append((SYSTEM_MODIFIED, None))
    return out


def dated_name(entity: str, fmt: str, stamp: str) -> str:
    return f"{entity}_{stamp}.{fmt}"


def _system_modified(row: dict) -> object:
    ts = row.get("cdc_ts")
    return ts if ts not in (None, "") else row.get("updated_at")


def convert_file(src: Path, dest: Path, fmt: str) -> tuple[int, int]:
    """Write src in the delivered layout to dest. Returns (rows written, deleted rows not delivered)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if fmt == "csv":
        with open(src, newline="", encoding="utf-8") as fi:
            reader = csv.DictReader(fi)
            cols = source_columns(reader.fieldnames or [])
            rows = list(reader)
        keep = [r for r in rows if r.get("cdc_op") != "D"]
        with open(dest, "w", newline="", encoding="utf-8") as fo:
            w = csv.writer(fo)
            w.writerow([n for n, _ in cols])
            for r in keep:
                w.writerow([_system_modified(r) if c is None else r[c] for _, c in cols])
        return len(keep), len(rows) - len(keep)
    if fmt == "json":
        lines = [json.loads(line) for line in src.read_text(encoding="utf-8").splitlines() if line.strip()]
        cols = source_columns(list(lines[0].keys()) if lines else [])
        keep = [r for r in lines if r.get("cdc_op") != "D"]
        with open(dest, "w", encoding="utf-8") as fo:
            for r in keep:
                fo.write(json.dumps({n: (_system_modified(r) if c is None else r.get(c)) for n, c in cols},
                                    ensure_ascii=False) + "\n")
        return len(keep), len(lines) - len(keep)
    if fmt == "parquet":
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        table = pq.read_table(src)
        total = table.num_rows
        if "cdc_op" in table.column_names:
            table = table.filter(pc.not_equal(pc.fill_null(table["cdc_op"], ""), "D"))
        cols = source_columns(table.column_names)
        arrays = []
        for _, c in cols:
            if c is not None:
                arrays.append(table[c])
            elif "cdc_ts" in table.column_names and "updated_at" in table.column_names:
                arrays.append(pc.coalesce(table["cdc_ts"], table["updated_at"]))
            else:
                arrays.append(table["cdc_ts" if "cdc_ts" in table.column_names else "updated_at"])
        import pyarrow as pa

        out = pa.table(arrays, names=[n for n, _ in cols])
        pq.write_table(out, dest)
        return out.num_rows, total - out.num_rows
    raise ValueError(f"Unsupported format: {fmt}")
