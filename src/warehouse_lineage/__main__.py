"""`warehouse-lineage databricks`, `snowflake` and `bigquery`: OpenLineage events from a
warehouse's history."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from openlineage.client.serde import Serde

from warehouse_lineage import __version__, bigquery, databricks, snowflake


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
    sf = sources.add_parser(
        "snowflake",
        help="rows of SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY joined to QUERY_HISTORY, as JSON",
    )
    sf.add_argument(
        "access_history", type=Path, help="the export, a JSON array or one row per line"
    )
    sf.add_argument(
        "--account",
        required=True,
        help="the account as ORG-ACCOUNT, as dbt-ol names it in a dataset's namespace",
    )
    sf.add_argument(
        "--reported",
        type=Path,
        nargs="*",
        default=[],
        help="OpenLineage events already sent; work they report is left out",
    )
    sf.add_argument("--out", type=Path, help="write the events here instead of stdout")
    bq = sources.add_parser(
        "bigquery", help="rows of `region-…`.INFORMATION_SCHEMA.JOBS_BY_PROJECT, as JSON"
    )
    bq.add_argument("jobs", type=Path, help="the export, a JSON array or one row per line")
    bq.add_argument(
        "--reported",
        type=Path,
        nargs="*",
        default=[],
        help="OpenLineage events already sent; work they report is left out",
    )
    bq.add_argument("--out", type=Path, help="write the events here instead of stdout")
    args = parser.parse_args(argv)

    if args.source == "bigquery":
        found = bigquery.convert(
            bigquery.read_rows(args.jobs), reported=bigquery.read_reported(args.reported)
        )
        events, reported = found.events, found.runs_reported
        left_out = (
            f"{found.results_not_tables} query results kept in an anonymous table left out; "
            f"{found.runs_unfinished} unfinished jobs left out"
        )
    elif args.source == "snowflake":
        result = snowflake.convert(
            snowflake.read_rows(args.access_history),
            account=args.account,
            reported=snowflake.read_reported(args.reported),
        )
        events, reported = result.events, result.runs_reported
        left_out = f"{result.objects_not_tables} objects other than a table or view left out"
    else:
        converted = databricks.convert(
            databricks.read_rows(args.table_lineage),
            host=args.host,
            reported=databricks.read_reported(args.reported),
            history=databricks.read_history(args.query_history) if args.query_history else None,
        )
        events, reported = converted.events, converted.runs_reported
        left_out = (
            f"{converted.rows_not_tables} rows naming something other than a table or view left out"
        )
    lines = "".join(Serde.to_json(event) + "\n" for event in events)
    if args.out:
        args.out.write_text(lines)
    else:
        sys.stdout.write(lines)
    print(
        f"{len(events)} runs written; {reported} left out as already reported; {left_out}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
