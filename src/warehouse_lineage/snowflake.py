"""Snowflake: OpenLineage runs from the rows of `SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY`.

`ACCESS_HISTORY` holds one row per statement, so each row becomes one run: every table
or view the statement read is an input, from `DIRECT_OBJECTS_ACCESSED` (a view read
through is named there) and `BASE_OBJECTS_ACCESSED` (the tables beneath it), and every
one it wrote is an output, from `OBJECTS_MODIFIED` and, for a statement that created or
replaced one, `OBJECT_MODIFIED_BY_DDL`. The rows are expected joined to `QUERY_HISTORY`
for `QUERY_TYPE`, `QUERY_TEXT` and `QUERY_TAG`, as the probe in qedro#76 exports them,
and read without them too.

Tables are named as `ACCESS_HISTORY` names them, `DATABASE.SCHEMA.TABLE` with Snowflake's
upper-case for an unquoted identifier, in namespace `snowflake://<ORG-ACCOUNT>`, the
namespace `dbt-ol` gives. `dbt-ol` spells the name as the dbt project does
(`ACME_PROBE.acme.crm_customers`), so a reader has to compare the two the way Snowflake
resolves an unquoted identifier, as qedro does since qedro#85.

An object that is not a table or a view (a stage, a function, a stream) adds no dataset
and is counted, so the caller can say how much of the history it left out.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import dataset_type_dataset, job_type_job

from warehouse_lineage import PRODUCER

#: What an `objectDomain` says of a dataset, and how the standard `datasetType` facet
#: says it. Snowflake's documentation spells the domains both as `Table` and as `TABLE`,
#: so they are compared upper-cased. A view stores no rows; the others do.
DOMAINS: Mapping[str, tuple[str, str | None]] = {
    "TABLE": ("TABLE", None),
    "VIEW": ("VIEW", None),
    "MATERIALIZED VIEW": ("VIEW", "MATERIALIZED"),
    "EXTERNAL TABLE": ("TABLE", "EXTERNAL"),
    "DYNAMIC TABLE": ("TABLE", "DYNAMIC"),
    "ICEBERG TABLE": ("TABLE", "ICEBERG"),
}

#: The DDL operations that leave the object holding what the statement wrote. An
#: `ALTER` or a `DROP` writes no rows.
WRITES_BY_DDL = frozenset({"CREATE", "REPLACE"})

#: The comment dbt puts on every statement it runs; on Snowflake it comes last.
DBT_COMMENT = re.compile(r'/\*\s*(\{"app":\s*"dbt".*?\})\s*\*/\s*;?\s*$', re.DOTALL)
#: A team's own comment at the start of a statement, which names the work.
LEADING_COMMENT = re.compile(r"^\s*--\s*(\S[^\n]*?)\s*$")
#: dbt's node types whose statements `dbt-ol` reports; it sends nothing for a seed's.
DBT_REPORTED = frozenset({"model", "test", "snapshot"})


def read_rows(path: Path) -> list[dict]:
    """Rows from an export: a JSON array, as the probe writes it, or one row per line."""
    text = path.read_text()
    try:
        rows = json.loads(text)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    return rows if isinstance(rows, list) else [rows]


def dbt_node(text: str) -> str | None:
    """The dbt node a statement ran for, from the comment dbt ends it with."""
    if match := DBT_COMMENT.search(text):
        try:
            return json.loads(match.group(1)).get("node_id")
        except json.JSONDecodeError:
            return None
    return None


def job_name(row: dict) -> str:
    """dbt's node, else the query tag, else a leading comment, else the query id."""
    text = row.get("QUERY_TEXT") or ""
    if node := dbt_node(text):
        kind, _, rest = node.partition(".")
        name = rest.partition(".")[2] or rest  # the project's name is in the namespace
        return f"dbt.{kind}.{name.rsplit('.', 1)[0] if kind == 'test' else name}"
    if tag := (row.get("QUERY_TAG") or "").strip():
        return tag
    if match := LEADING_COMMENT.match(text.split("\n", 1)[0]):
        return match.group(1)
    return f"snowflake.query.{row['QUERY_ID']}"


def at(value: str) -> datetime:
    """A time as the connector writes it, `2026-12-05 18:44:10.224000+00:00`, in UTC."""
    found = datetime.fromisoformat(value)
    return found if found.tzinfo else found.replace(tzinfo=UTC)


@dataclass(frozen=True)
class Invocation:
    """One `dbt-ol` invocation, from its parent run's START to its COMPLETE."""

    start: datetime
    end: datetime
    #: The dbt projects whose nodes it reported, from their `dbt_node` facets.
    projects: frozenset[str]


@dataclass(frozen=True)
class Reported:
    """What OpenLineage events already sent say they cover."""

    #: Query ids in `externalQuery` facets.
    query_ids: frozenset[str] = frozenset()
    #: `dbt-ol`'s invocations: it reported every model and test each one ran.
    dbt_invocations: tuple[Invocation, ...] = ()

    def covers(self, row: dict) -> bool:
        """Whether these events already report the statement in *row*.

        By query id, which `dbt-ol` gives every model on Snowflake. A dbt test has none,
        and dbt's comment on Snowflake names the node but not the invocation, so a
        model's or test's statement is also covered when it started inside a `dbt-ol`
        invocation of the same project. A seed's load is never covered: `dbt-ol`
        reports no seed.
        """
        if row.get("QUERY_ID") in self.query_ids:
            return True
        node = dbt_node(row.get("QUERY_TEXT") or "")
        if not node:
            return False
        kind, _, rest = node.partition(".")
        project = rest.partition(".")[0]
        if kind not in DBT_REPORTED:
            return False
        started = at(row["QUERY_START_TIME"])
        return any(
            i.start <= started <= i.end and project in i.projects for i in self.dbt_invocations
        )


def read_events(paths: Iterable[Path]) -> Iterator[dict]:
    """Events from files holding one event each, as the file transport writes with
    `append: false`, or one event per line."""
    for path in paths:
        text = path.read_text()
        try:
            yield json.loads(text)
        except json.JSONDecodeError:
            yield from (json.loads(line) for line in text.splitlines() if line.strip())


def read_reported(paths: Iterable[Path]) -> Reported:
    """What the OpenLineage events in *paths* report.

    An invocation is a run that the runs of dbt nodes name as their parent; its own
    START and COMPLETE (or FAIL) bound it. A seed's invocation has no such runs, since
    `dbt-ol` reports no seed, and is no invocation here.
    """
    query_ids: set[str] = set()
    starts: dict[str, datetime] = {}
    ends: dict[str, datetime] = {}
    projects: dict[str, set[str]] = {}
    for event in read_events(paths):
        run = event.get("run", {})
        facets = run.get("facets", {})
        if query := facets.get("externalQuery", {}).get("externalQueryId"):
            query_ids.add(query)
        times = starts if event.get("eventType") == "START" else ends
        times[run["runId"]] = at(event["eventTime"])
        parent = (facets.get("parent") or {}).get("run", {}).get("runId")
        node = ((event.get("job") or {}).get("facets") or {}).get("dbt_node") or {}
        if parent and node.get("unique_id"):
            projects.setdefault(parent, set()).add(node["unique_id"].split(".")[1])
    invocations = tuple(
        Invocation(starts[r], ends[r], frozenset(found))
        for r, found in sorted(projects.items())
        if r in starts and r in ends
    )
    return Reported(frozenset(query_ids), invocations)


#: Nothing reported: the default when no events are given.
NOTHING = Reported()


@dataclass
class Converted:
    events: list[RunEvent] = field(default_factory=list)
    #: Objects named that are not a table or view, left out of the events.
    objects_not_tables: int = 0
    #: Statements left out because another producer's events already report them.
    runs_reported: int = 0


def objects(value) -> list[dict]:
    """A VARIANT column's objects: an array, one object (`OBJECT_MODIFIED_BY_DDL`), or
    nothing; the connector may also have left it as JSON text."""
    if isinstance(value, str):
        value = json.loads(value) if value.strip() else None
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def dataset_facets(kind: str) -> dict:
    """The `datasetType` facet for an object of domain *kind*."""
    dataset_type, sub_type = DOMAINS[kind]
    return {
        "datasetType": dataset_type_dataset.DatasetTypeDatasetFacet(
            datasetType=dataset_type, subType=sub_type, producer=PRODUCER
        )
    }


def convert(rows: Iterable[dict], account: str, reported: Reported = NOTHING) -> Converted:
    """Write one event for each statement in *rows*.

    *account* is the account as `dbt-ol` puts it in a dataset's namespace, `ORG-ACCOUNT`.
    *reported* says what events already sent cover (`read_reported`); a statement they
    cover is left out, so the same work is not counted twice.
    """
    namespace = f"snowflake://{account}"
    out = Converted()
    for row in sorted(rows, key=lambda r: (r["QUERY_START_TIME"], r["QUERY_ID"])):
        if reported.covers(row):
            out.runs_reported += 1
            continue
        inputs: dict[str, str] = {}
        outputs: dict[str, str] = {}
        sides = [
            (inputs, objects(row.get("DIRECT_OBJECTS_ACCESSED"))),
            (inputs, objects(row.get("BASE_OBJECTS_ACCESSED"))),
            (outputs, objects(row.get("OBJECTS_MODIFIED"))),
        ]
        ddl = objects(row.get("OBJECT_MODIFIED_BY_DDL"))
        sides.append((outputs, [o for o in ddl if o.get("operationType") in WRITES_BY_DDL]))
        for found, named in sides:
            for obj in named:
                kind = (obj.get("objectDomain") or "").upper()
                if kind in DOMAINS and obj.get("objectName"):
                    found[obj["objectName"]] = kind
                else:
                    out.objects_not_tables += 1
        # A DELETE or a MERGE reads the table it writes, to find the rows; as lineage
        # that is the table derived from itself, which says nothing, so only the write
        # stays, as Databricks' lineage table records the same statements.
        for name in outputs:
            inputs.pop(name, None)
        if not inputs and not outputs:
            continue
        facets = {}
        if row.get("QUERY_TYPE"):
            facets["jobType"] = job_type_job.JobTypeJobFacet(
                processingType="BATCH",
                integration="SNOWFLAKE",
                jobType=row["QUERY_TYPE"],
                producer=PRODUCER,
            )
        ended = row.get("END_TIME") or row["QUERY_START_TIME"]
        failed = row.get("EXECUTION_STATUS") not in (None, "SUCCESS")
        out.events.append(
            RunEvent(
                eventType=RunState.FAIL if failed else RunState.COMPLETE,
                eventTime=at(ended).isoformat(),
                run=Run(
                    runId=str(uuid.uuid5(uuid.NAMESPACE_URL, f"{namespace}/{row['QUERY_ID']}"))
                ),
                job=Job(namespace=namespace, name=job_name(row), facets=facets),
                inputs=[
                    InputDataset(namespace=namespace, name=n, facets=dataset_facets(k))
                    for n, k in sorted(inputs.items())
                ],
                outputs=[
                    OutputDataset(namespace=namespace, name=n, facets=dataset_facets(k))
                    for n, k in sorted(outputs.items())
                ],
                producer=PRODUCER,
            )
        )
    return out
