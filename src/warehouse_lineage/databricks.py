"""Databricks: OpenLineage runs from the rows of `system.access.table_lineage`.

Each row says that one entity (a job run, a notebook, a SQL statement) read a source and
wrote a target, or only read. Rows of the same run of the same entity become one run here,
with every table it read as an input and every table it wrote as an output, and one
COMPLETE event at the time of its last row. Tables are named as `dbt-ol` names them on
Databricks, `catalog.schema.table` in namespace `databricks://<workspace host>`, so a
converted run and a `dbt-ol` run that touch the same table name the same dataset.

A row whose source or target is not a table or a view (a path, a volume) adds no dataset
and is counted, so the caller can say how much of the history it left out.
"""

from __future__ import annotations

import json
import uuid
from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState

from warehouse_lineage import PRODUCER

#: What `source_type` and `target_type` say of a dataset this writes.
TABLES = frozenset({"TABLE", "VIEW", "MATERIALIZED_VIEW", "STREAMING_TABLE"})


def read_rows(path: Path) -> Iterator[dict]:
    """Rows from an export: one JSON object per line, as Spark's JSON writer writes them."""
    for line in path.read_text().splitlines():
        if line.strip():
            yield json.loads(line)


@dataclass
class Converted:
    events: list[RunEvent] = field(default_factory=list)
    #: Rows naming a source or target that is not a table or view, left out of the events.
    rows_not_tables: int = 0
    #: Runs left out because another producer's events already report them.
    runs_reported: int = 0


def event_time(row: dict) -> datetime:
    """When the row was recorded, from either form an export writes it in.

    Spark's JSON writer gives `2026-11-28T16:42:57.165Z`; a SQL client's rows, written
    with `str()`, give `2026-12-09 18:10:47.084000+00:00`, which the OpenLineage client
    refuses as an event time. Both read the same here.
    """
    at = datetime.fromisoformat(row["event_time"])
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def run_key(row: dict) -> tuple[str, ...]:
    """What makes two rows the same run: the entity and its run, else the event."""
    entity_type, entity_id = row.get("entity_type"), row.get("entity_id")
    if entity_type and entity_id and row.get("entity_run_id"):
        return (entity_type, entity_id, row["entity_run_id"])
    if row.get("statement_id"):
        return ("STATEMENT", row["statement_id"])
    return ("EVENT", row["event_id"])


def job_name(key: tuple[str, ...]) -> str:
    """`databricks.job.<id>` for a job, and the same shape for any other entity."""
    return f"databricks.{key[0].lower()}.{key[1]}"


def convert(rows: Iterable[dict], host: str, reported: frozenset[str] = frozenset()) -> Converted:
    """Group *rows* into runs and write one COMPLETE event for each.

    *host* is the workspace's host, as `dbt-ol` puts it in a dataset's namespace.
    *reported* holds statement ids another producer's events already carry (`dbt-ol`'s
    `externalQuery.externalQueryId`); a run of one of those statements is left out, so the
    same work is not counted twice.
    """
    namespace = f"databricks://{host}"
    runs: dict[tuple[str, ...], list[dict]] = defaultdict(list)
    for row in rows:
        runs[run_key(row)].append(row)

    out = Converted()
    for key, group in sorted(runs.items()):
        if key[0] == "STATEMENT" and key[1] in reported:
            out.runs_reported += 1
            continue
        inputs: set[str] = set()
        outputs: set[str] = set()
        for row in group:
            for side, found in (("source", inputs), ("target", outputs)):
                name = row.get(f"{side}_table_full_name")
                if name is None and row.get(f"{side}_type") is None:
                    continue  # a read writes nothing, and that is not a gap
                if row.get(f"{side}_type") in TABLES and name:
                    found.add(name)
                else:
                    out.rows_not_tables += 1
        if not inputs and not outputs:
            continue
        out.events.append(
            RunEvent(
                eventType=RunState.COMPLETE,
                eventTime=max(event_time(row) for row in group).isoformat(),
                run=Run(runId=str(uuid.uuid5(uuid.NAMESPACE_URL, f"{namespace}/{'/'.join(key)}"))),
                job=Job(namespace=namespace, name=job_name(key)),
                inputs=[InputDataset(namespace=namespace, name=n) for n in sorted(inputs)],
                outputs=[OutputDataset(namespace=namespace, name=n) for n in sorted(outputs)],
                producer=PRODUCER,
            )
        )
    return out


def reported_ids(paths: Iterable[Path]) -> frozenset[str]:
    """The statement ids in `externalQuery` facets of OpenLineage events.

    A file holds one event, as the file transport writes with `append: false`, or one
    event per line.
    """
    found = set()
    for path in paths:
        text = path.read_text()
        try:
            events = [json.loads(text)]
        except json.JSONDecodeError:
            events = [json.loads(line) for line in text.splitlines() if line.strip()]
        for event in events:
            facet = event.get("run", {}).get("facets", {}).get("externalQuery", {})
            if facet.get("externalQueryId"):
                found.add(facet["externalQueryId"])
    return frozenset(found)
