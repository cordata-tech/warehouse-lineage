"""What the package can reach, as SECURITY.md states it."""

from __future__ import annotations

import ast
from pathlib import Path

from openlineage.client.serde import Serde

from warehouse_lineage.databricks import convert, read_rows

SRC = Path(__file__).parent.parent / "src" / "warehouse_lineage"
CAPTURE = Path(__file__).parent / "fixtures" / "databricks-15.4-lineage" / "table_lineage.json"

#: Top-level modules that open a connection. openlineage's own transports are not
#: imported: events are serialised here and written to a file or stdout.
NETWORK = {
    "socket", "ssl", "http", "urllib", "urllib3", "requests", "httpx", "aiohttp",
    "databricks", "snowflake", "google", "boto3", "botocore", "psycopg", "psycopg2",
}  # fmt: skip


def imported(path: Path) -> set[str]:
    names = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module)
    return names


def test_the_package_opens_no_connection():
    for path in SRC.glob("*.py"):
        for name in imported(path):
            top = name.split(".")[0]
            assert top not in NETWORK, f"{path.name} imports {name}"
            assert not name.startswith("openlineage.client.transport"), f"{path.name}: {name}"


def test_who_ran_a_statement_stays_out_of_the_events():
    rows = list(read_rows(CAPTURE))
    users = {row["created_by"] for row in rows}
    assert users == {"erika.mustermann@acme.example"}
    events = "".join(
        Serde.to_json(e)
        for e in convert(rows, host="dbc-00000000-0000.cloud.databricks.com").events
    )
    for user in users:
        assert user not in events
