import argparse
import json
import sys
from pathlib import Path

import duckdb

from .demo import run_demo
from .pipeline import DB_NAME, load_month
from .sources import DATA, read_manifest


def main():
    parser = argparse.ArgumentParser(description="Build and query a local NYC taxi warehouse.")
    parser.add_argument("--data-dir", type=Path, default=DATA, help="Raw cache and DuckDB directory")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in [("ingest", "Load a month, fetching missing raw data"),
                            ("rebuild", "Recompute a month offline from its raw file")]:
        commands.add_parser(name, help=help_text).add_argument("month", choices=sorted(read_manifest()["months"]))
    commands.add_parser("demo", help="Load all three months and verify two replacements")
    query = commands.add_parser("query", help="Run a SELECT against the published database")
    statement = query.add_mutually_exclusive_group(required=True)
    statement.add_argument("--file", type=Path)
    statement.add_argument("--sql")
    args = parser.parse_args()
    try:
        if args.command == "demo":
            run_demo(args.data_dir)
        elif args.command == "query":
            sql = args.file.read_text(encoding="utf-8") if args.file else args.sql
            with duckdb.connect(str(args.data_dir / DB_NAME), read_only=True) as db:
                # DuckDB renders Unicode tables even when Windows redirects stdout.
                sys.stdout.reconfigure(encoding="utf-8")
                db.sql(sql).show(max_rows=40, max_width=160)
        else:
            print(json.dumps(load_month(args.month, args.command, args.data_dir), indent=2))
    except (OSError, ValueError, RuntimeError, duckdb.Error) as exc:
        parser.exit(1, f"taxi: {exc}\n")


if __name__ == "__main__":
    sys.exit(main())
