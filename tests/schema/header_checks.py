# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""HEADER rules - checks on a source file before it is loaded.

    file_name_pattern  the file name matches the rule's regex (e.g. ^stores(_[0-9]{8})?[.]csv$) and its date is real
                       (an archive time suffix _<HHMMSS> is ignored: a RELOAD reads archived files)
    not_empty          the file has bytes and a header (a header-only file passes: it means "no changes")
    header_match       the file's columns = the stage table's business columns (none missing, none extra, no duplicates)
    header_order       csv only: the columns are in the table's order (JSON readers sort keys, parquet is by name)

What happens when an ERROR rule fails:
    - bad name, empty file, missing or duplicate columns -> the file moves to error/<system>/YYYY/MM/DD/
    - only NEW columns                                    -> the file stays in raw/; add the column (ALTER TABLE) and re-run
    In both cases no later file of this table is loaded in this run (the watermark must not skip the bad file's rows).
"""

from __future__ import annotations

import csv
import os
import re
from collections import Counter
from datetime import date
from typing import TYPE_CHECKING, Callable

from tests.dq import ERROR, FAILED, Outcome, Rule, sample_text

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame

    from tests.dq import DQRun


def file_name_pattern(rule: Rule, file_name: str) -> Outcome:
    if not rule.expression:
        return Outcome.skipped("no regex in dq_rules.expression")
    # archived copies may carry a time suffix (<name>_<HHMMSS>.<ext>, the name was taken that day): check the name
    # as delivered (a RELOAD reads files from archive/)
    file_name = re.sub(r"_\d{6}(?=\.[^.]+$)", "", file_name)
    ok = re.fullmatch(rule.expression, file_name) is not None
    stamp = re.search(r"_(\d{8})\.", file_name)
    if ok and stamp:
        try:
            date(int(stamp[1][:4]), int(stamp[1][4:6]), int(stamp[1][6:]))
        except ValueError:
            return Outcome(FAILED, 1, 1, rule.expression, file_name, file_name, f"{file_name}: {stamp[1]} is not a real date")
    return Outcome.check(ok, checked=1, failed=0 if ok else 1, expected=rule.expression, actual=file_name,
                         message=f"{file_name} {'matches' if ok else 'does not match'} {rule.expression}")


def not_empty(rule: Rule, size: int, columns: int, rows: int) -> Outcome:
    ok = size > 0 and columns > 0
    what = "0 bytes" if size == 0 else ("no header" if not columns else f"{columns} columns, {rows} data rows")
    note = " (header only: no changes delivered)" if ok and rows == 0 else ""
    return Outcome.check(ok, checked=1, failed=0 if ok else 1, expected="bytes and a header", actual=what,
                         message=f"file has {what}{note}")


def csv_header(path: str) -> list[str]:
    with open(path, newline="", encoding="utf-8-sig") as fh:
        return next(csv.reader(fh), [])


def compare_header(expected: list[str], file_columns: list[str], excluded: tuple[str, ...]) -> dict:
    """missing / extra / duplicate columns of a file against the stage business columns (UPPER CASE)."""
    from retail_insights.framework.stage import stage_business_columns
    dups = sorted(c for c, n in Counter(c.upper() for c in file_columns).items() if n > 1)
    mapped = stage_business_columns(list(dict.fromkeys(file_columns)), excluded)
    return {"missing": [c for c in expected if c not in mapped],
            "extra": [c for c in mapped if c not in expected],
            "duplicate": dups, "mapped": mapped}


def header_match(rule: Rule, cmp: dict, expected: list[str], target: str) -> Outcome:
    problems = []
    if cmp["missing"]:
        problems.append(f"missing {cmp['missing']}")
    if cmp["duplicate"]:
        problems.append(f"duplicate {cmp['duplicate']}")
    if cmp["extra"]:
        add = ", ".join(f"{c} STRING" for c in cmp["extra"])
        problems.append(f"new {cmp['extra']} -> add to the DDL script and run ALTER TABLE {target} ADD COLUMNS ({add})")
    bad = cmp["missing"] + cmp["duplicate"] + cmp["extra"]
    return Outcome.check(not problems, checked=len(expected), failed=len(bad),
                         expected=f"{len(expected)} columns", actual=f"{len(cmp['mapped'])} columns",
                         sample=sample_text(bad),
                         message="; ".join(problems) if problems else f"all {len(expected)} business columns present")


def header_order(rule: Rule, cmp: dict, expected: list[str], file_format: str) -> Outcome:
    if file_format != "csv":
        return Outcome.skipped(f"{file_format}: columns are matched by name")
    order = [c for c in cmp["mapped"] if c in expected]
    want = [c for c in expected if c in order]
    ok = order == want
    moved = [c for c, w in zip(order, want) if c != w]
    return Outcome.check(ok, checked=len(order), failed=len(moved), expected=",".join(want)[:500],
                         actual=",".join(order)[:500], sample=sample_text(moved),
                         message="columns in table order" if ok else f"{len(moved)} column(s) out of order")


def run(dq: "DQRun", source_path: str, file_format: str, read: Callable[[str], "DataFrame"]) -> "DataFrame | None":
    rules = {r.rule_type: r for r in dq.rules_of("HEADER")}
    raw_rel = os.path.relpath(source_path, dq.cfg.landing_root).replace(os.sep, "/")
    name = os.path.basename(source_path)
    stop: list[str] = []          # failed ERROR rules
    keep_in_raw = False

    def done(rule: Rule, outcome: Outcome) -> None:
        dq.record(rule, outcome, source_file=raw_rel)
        if outcome.status == FAILED and rule.severity == ERROR:
            stop.append(f"{rule.rule_type}: {outcome.message}")

    if "file_name_pattern" in rules:
        done(rules["file_name_pattern"], file_name_pattern(rules["file_name_pattern"], name))

    size = os.path.getsize(source_path)
    df = None
    if stop:                                     # bad name: the file is not opened
        if "not_empty" in rules:
            dq.record(rules["not_empty"], Outcome.skipped("not checked: the file name failed"), source_file=raw_rel)
    else:
        if size > 0:
            try:
                df = read(source_path)
            except Exception as e:  # noqa: BLE001 - unreadable file
                stop.append(f"file could not be read: {type(e).__name__}: {str(e)[:300]}")
        rows = df.count() if df is not None else 0
        if "not_empty" in rules:
            done(rules["not_empty"], not_empty(rules["not_empty"], size, len(df.columns) if df is not None else 0, rows))

    if df is not None and not stop and ({"header_match", "header_order"} & rules.keys()):
        expected = dq.business_columns
        file_cols = csv_header(source_path) if file_format == "csv" else list(df.columns)
        cmp = compare_header(expected, file_cols, dq.excluded_columns)
        if "header_match" in rules:
            before = len(stop)
            done(rules["header_match"], header_match(rules["header_match"], cmp, expected, dq.target_table))
            keep_in_raw = len(stop) > before and not cmp["missing"] and not cmp["duplicate"]
        if "header_order" in rules:
            done(rules["header_order"], header_order(rules["header_order"], cmp, expected, file_format))

    if not stop:
        return df
    if keep_in_raw:
        dq.stop_message = f"{raw_rel} kept in raw/ - {stop[-1]}"
    else:
        err_rel = dq.move_to_error(source_path)
        dq.stop_message = f"{raw_rel} moved to {err_rel} - " + " | ".join(stop)
    print("STOP:", dq.stop_message)
    return None
