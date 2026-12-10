"""Databricks: OpenLineage runs from the rows of `system.access.table_lineage`.

Each row says that one entity (a job run, a notebook, a SQL statement) read a source and
wrote a target, or only read. Rows of the same run of the same entity become one run here,
with every table it read as an input and every table it wrote as an output, and one
COMPLETE event at the time of its last row. Tables are named as `dbt-ol` names them on
Databricks, `catalog.schema.table` in namespace `databricks://<workspace host>`, so a
converted run and a `dbt-ol` run that touch the same table name the same dataset.

`system.query.history`, when given, says what each statement was, which the lineage rows
cannot: a `SELECT` through a view leaves a row from the view's table to the view, the
same shape as creating it, and a `DELETE` leaves a write with no read. It also names the
work: dbt tags every statement it runs, and a team's own statements can start with a
comment saying what they are.

A row whose source or target is not a table or a view (a path, a volume) adds no dataset
and is counted, so the caller can say how much of the history it left out.
"""

from __future__ import annotations

import json
import re
import uuid
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import dataset_type_dataset, job_type_job

from warehouse_lineage import PRODUCER

#: What `source_type` and `target_type` say of a dataset this writes, and how the
#: standard `datasetType` facet says it: a reader working out where erased rows can still
#: be needs to know that a view stores none, and a materialised view does.
TABLES: Mapping[str, tuple[str, str | None]] = {
    "TABLE": ("TABLE", None),
    "VIEW": ("VIEW", None),
    "MATERIALIZED_VIEW": ("VIEW", "MATERIALIZED"),
    "STREAMING_TABLE": ("TABLE", "STREAMING"),
}

#: Statement types that read and write nothing. A lineage row from one of these naming a
#: target is a view being read through, not written.
READS = frozenset({"SELECT", "SHOW", "DESCRIBE"})

#: The comment dbt puts at the start of every statement it runs, with its invocation.
DBT_COMMENT = re.compile(r'^\s*/\*\s*(\{.*?"app":\s*"dbt".*?\})\s*\*/', re.DOTALL)
#: A team's own comment at the start of a statement, which names the work.
LEADING_COMMENT = re.compile(r"^\s*--\s*(\S[^\n]*?)\s*$", re.MULTILINE)


def read_rows(path: Path) -> Iterator[dict]:
    """Rows from an export: one JSON object per line, as Spark's JSON writer writes them."""
    for line in path.read_text().splitlines():
        if line.strip():
            yield json.loads(line)


@dataclass(frozen=True)
class Statement:
    """What `system.query.history` says of one statement."""

    type: str | None = None
    #: The job's name, from dbt's tags or a leading comment, where there is one.
    name: str | None = None
    #: dbt's invocation, from the comment dbt puts on the statement.
    dbt_invocation: str | None = None
    #: What dbt built with it: `seed`, `table`, `view`, `test` …
    dbt_materialized: str | None = None


def statement(row: dict) -> Statement:
    text = row.get("statement_text") or ""
    tags = dict(tuple(tag) for tag in row.get("query_tags") or [] if len(tag) == 2)
    materialized, model = tags.get("@@dbt_materialized"), tags.get("@@dbt_model_name")
    invocation = None
    if match := DBT_COMMENT.match(text):
        try:
            invocation = json.loads(match.group(1)).get("invocation_id")
        except json.JSONDecodeError:
            invocation = None
    name = None
    if materialized and model:
        name = f"dbt.{materialized}.{model}"
    elif match := LEADING_COMMENT.match(text.split("\n", 1)[0]):
        name = match.group(1)
    return Statement(row.get("statement_type"), name, invocation, materialized)


def read_history(path: Path) -> dict[str, Statement]:
    """`system.query.history`, exported one row per line, by statement id."""
    return {row["statement_id"]: statement(row) for row in read_rows(path)}


@dataclass(frozen=True)
class Reported:
    """What OpenLineage events already sent say they cover."""

    #: Statement ids in `externalQuery` facets.
    query_ids: frozenset[str] = frozenset()
    #: dbt invocations in `dbt_run` facets: `dbt-ol` reported every model and test in them.
    dbt_invocations: frozenset[str] = frozenset()


def read_reported(paths: Iterable[Path]) -> Reported:
    """What OpenLineage events report. A file holds one event, as the file transport
    writes with `append: false`, or one event per line."""
    query_ids, invocations = set(), set()
    for path in paths:
        text = path.read_text()
        try:
            events = [json.loads(text)]
        except json.JSONDecodeError:
            events = [json.loads(line) for line in text.splitlines() if line.strip()]
        for event in events:
            facets = event.get("run", {}).get("facets", {})
            if query := facets.get("externalQuery", {}).get("externalQueryId"):
                query_ids.add(query)
            if invocation := (facets.get("dbt_run") or {}).get("invocation_id"):
                invocations.add(invocation)
    return Reported(frozenset(query_ids), frozenset(invocations))


#: Nothing reported: the default when no events are given.
NOTHING = Reported()


def reported_ids(paths: Iterable[Path]) -> frozenset[str]:
    """The statement ids in `externalQuery` facets of OpenLineage events."""
    return read_reported(paths).query_ids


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


def is_reported(key: tuple[str, ...], said: Statement | None, reported: Reported) -> bool:
    """Whether another producer's events already cover this run.

    By statement id where `dbt-ol` put the right one in `externalQuery`; it does not
    always, since for a model that sets Unity Catalog tags it gives the `ALTER … SET
    TAGS` that ran last rather than the statement that built the table. So also by dbt
    invocation: `dbt-ol` reports every model and test of an invocation it ran, and no
    seed, so a seed's load stays in.
    """
    if key[0] != "STATEMENT":
        return False
    if key[1] in reported.query_ids:
        return True
    return bool(
        said and said.dbt_invocation in reported.dbt_invocations and said.dbt_materialized != "seed"
    )


def dataset_facets(kind: str) -> dict:
    """The `datasetType` facet for a table or view the lineage row named as *kind*."""
    dataset_type, sub_type = TABLES[kind]
    return {
        "datasetType": dataset_type_dataset.DatasetTypeDatasetFacet(
            datasetType=dataset_type, subType=sub_type, producer=PRODUCER
        )
    }


def convert(
    rows: Iterable[dict],
    host: str,
    reported: Reported | frozenset[str] = NOTHING,
    history: Mapping[str, Statement] | None = None,
) -> Converted:
    """Group *rows* into runs and write one COMPLETE event for each.

    *host* is the workspace's host, as `dbt-ol` puts it in a dataset's namespace.
    *reported* says what events already sent cover (`read_reported`); a run they cover is
    left out, so the same work is not counted twice. *history* is `read_history`'s, by
    statement id.
    """
    if isinstance(reported, frozenset):
        reported = Reported(query_ids=reported)
    history = history or {}
    namespace = f"databricks://{host}"
    runs: dict[tuple[str, ...], list[dict]] = defaultdict(list)
    for row in rows:
        runs[run_key(row)].append(row)

    out = Converted()
    for key, group in sorted(runs.items()):
        said = history.get(key[1]) if key[0] == "STATEMENT" else None
        if is_reported(key, said, reported):
            out.runs_reported += 1
            continue
        inputs: set[str] = set()
        outputs: set[str] = set()
        types: dict[str, str] = {}
        for row in group:
            for side, found in (("source", inputs), ("target", outputs)):
                name = row.get(f"{side}_table_full_name")
                kind = row.get(f"{side}_type")
                if name is None and kind is None:
                    continue  # a read writes nothing, and that is not a gap
                if kind in TABLES and name:
                    found.add(name)
                    types[name] = kind
                else:
                    out.rows_not_tables += 1
        if said and said.type in READS:
            # A view read through: the row names its table as the source and the view
            # as the target. Both were read; nothing was written.
            inputs |= outputs
            outputs = set()
        if not inputs and not outputs:
            continue
        facets = {}
        if said and said.type:
            facets["jobType"] = job_type_job.JobTypeJobFacet(
                processingType="BATCH",
                integration="DATABRICKS",
                jobType=said.type,
                producer=PRODUCER,
            )
        out.events.append(
            RunEvent(
                eventType=RunState.COMPLETE,
                eventTime=max(event_time(row) for row in group).isoformat(),
                run=Run(runId=str(uuid.uuid5(uuid.NAMESPACE_URL, f"{namespace}/{'/'.join(key)}"))),
                job=Job(
                    namespace=namespace,
                    name=(said and said.name) or job_name(key),
                    facets=facets,
                ),
                inputs=[
                    InputDataset(namespace=namespace, name=n, facets=dataset_facets(types[n]))
                    for n in sorted(inputs)
                ],
                outputs=[
                    OutputDataset(namespace=namespace, name=n, facets=dataset_facets(types[n]))
                    for n in sorted(outputs)
                ],
                producer=PRODUCER,
            )
        )
    return out
