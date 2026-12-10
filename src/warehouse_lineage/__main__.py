"""`warehouse-lineage databricks`: OpenLineage events from an export of the lineage table."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from openlineage.client.serde import Serde

from warehouse_lineage import __version__, databricks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="warehouse-lineage",
        description="OpenLineage events from the history a warehouse keeps about its queries.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    sources = parser.add_subparsers(dest="source", required=True)
    db = sources.add_parser(
        "databricks", help="rows of system.access.table_lineage, exported as JSON lines"
    )
    db.add_argument("table_lineage", type=Path, help="the export, one row per line")
    db.add_argument(
        "--host",
        required=True,
        help="the workspace host, as dbt-ol names it in a dataset's namespace",
    )
    db.add_argument(
        "--reported",
        type=Path,
        nargs="*",
        default=[],
        help="OpenLineage events already sent; work they report is left out",
    )
    db.add_argument(
        "--query-history",
        type=Path,
        help="rows of system.query.history, exported as JSON lines: what each statement was",
    )
    db.add_argument("--out", type=Path, help="write the events here instead of stdout")
    args = parser.parse_args(argv)

    converted = databricks.convert(
        databricks.read_rows(args.table_lineage),
        host=args.host,
        reported=databricks.read_reported(args.reported),
        history=databricks.read_history(args.query_history) if args.query_history else None,
    )
    lines = "".join(Serde.to_json(event) + "\n" for event in converted.events)
    if args.out:
        args.out.write_text(lines)
    else:
        sys.stdout.write(lines)
    print(
        f"{len(converted.events)} runs written; {converted.runs_reported} left out as already "
        f"reported; {converted.rows_not_tables} rows naming something other than a table "
        f"or view left out",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
