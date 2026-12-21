"""Run the repository's .sql scripts from a notebook (keeps SQL as the single source of truth)."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import SparkSession


def split_sql_statements(sql_text: str) -> list[str]:
    """Split a script on ';' outside quotes, dropping '--' comment lines and empty statements."""
    statements, buf = [], []
    in_single = in_double = False
    for line in sql_text.splitlines():
        if not in_single and not in_double and line.strip().startswith("--"):
            continue
        i = 0
        while i < len(line):
            ch = line[i]
            if ch == "'" and not in_double:
                # '' inside a string is an escaped quote
                if in_single and i + 1 < len(line) and line[i + 1] == "'":
                    buf.append("''")
                    i += 2
                    continue
                in_single = not in_single
            elif ch == '"' and not in_single:
                in_double = not in_double
            elif ch == "\\" and in_single and i + 1 < len(line):
                buf.append(line[i:i + 2])
                i += 2
                continue
            if ch == ";" and not in_single and not in_double:
                stmt = "".join(buf).strip()
                if stmt:
                    statements.append(stmt)
                buf = []
            else:
                buf.append(ch)
            i += 1
        buf.append("\n")
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def run_sql_file(spark: "SparkSession", path: str | Path, verbose: bool = True) -> int:
    """Execute every statement in a .sql file. Returns the number of statements run."""
    text = Path(path).read_text(encoding="utf-8")
    statements = split_sql_statements(text)
    for n, stmt in enumerate(statements, start=1):
        if verbose:
            first = stmt.splitlines()[0][:100]
            print(f"  [{n}/{len(statements)}] {first}")
        spark.sql(stmt)
    return len(statements)
