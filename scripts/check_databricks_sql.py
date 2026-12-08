"""Static gate for Databricks SQL produced by `scripts/dbx_offline_compile.py`.

1. Parses every compiled model/test/analysis with sqlglot's Databricks dialect (syntax errors fail the gate).
2. Fails on functions that exist in DuckDB but NOT in Databricks SQL (a leaked DuckDB-ism means a model
   should use a dbt cross-database macro or an adapter-dispatched macro instead).

Usage:
    python scripts/check_databricks_sql.py [compiled_dir]      (default: dbt/target/compiled)
"""
from __future__ import annotations

import pathlib
import re
import sys

import sqlglot
from sqlglot.errors import ParseError

# DuckDB-only (or DuckDB-signature) functions that must never reach Databricks.
DUCKDB_ONLY = [
    "read_parquet", "read_csv", "read_csv_auto", "read_json", "read_json_auto", "parquet_scan",
    "epoch_ms", "epoch_us", "epoch_ns", "strftime", "strptime", "list_value", "list_aggregate",
    "list_transform", "list_filter", "struct_pack", "regexp_matches", "json_extract_string",
    "string_split", "str_split", "arg_max", "arg_min", "date_diff", "datesub", "today",
    "generate_series", "unnest", "dayofweekiso", "isodow",
]
_PATTERN = re.compile(r"\b(" + "|".join(DUCKDB_ONLY) + r")\s*\(", re.IGNORECASE)
_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)


def main() -> int:
    root = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "dbt/target/compiled")
    files = sorted(p for p in root.rglob("*.sql") if p.is_file())
    if not files:
        print(f"No compiled SQL found under {root}. Run scripts/dbx_offline_compile.py first.")
        return 1
    failures = 0
    for path in files:
        sql = path.read_text(encoding="utf-8").strip()
        if not sql:
            continue
        rel = path.relative_to(root)
        try:
            sqlglot.parse(sql, read="databricks")
        except ParseError as err:
            failures += 1
            print(f"PARSE FAIL  {rel}: {str(err).splitlines()[0]}")
        hits = sorted({m.group(1).lower() for m in _PATTERN.finditer(_COMMENTS.sub("", sql))})
        if hits:
            failures += 1
            print(f"DUCKDB-ONLY {rel}: {', '.join(hits)}")
    print(f"Databricks SQL check: {len(files)} files, {failures} problem(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
