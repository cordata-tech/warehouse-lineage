"""BigQuery: OpenLineage runs from the rows of `INFORMATION_SCHEMA.JOBS`.

`JOBS` (the same view as `JOBS_BY_PROJECT`) holds one row per job, so each finished job
becomes one run: every table it read is an input, from `referenced_tables`, every view
it read through is one too, from `referenced_logical_views`, and the table it wrote is
the output, from `destination_table`. A `SELECT` whose result BigQuery keeps in an
anonymous table writes nothing anyone named; that destination is left out and counted.

Tables are named `project.dataset.table` in namespace `bigquery`, as `dbt-ol` names
them, so the two meet without translation.

`dbt-ol` gives each model's run its job as `externalQuery`, `project:LOCATION.<job id>`,
and every dbt job carries the label `dbt_invocation_id`, which `dbt-ol` puts in each
model's and test's `dbt_run` facet. A job either of those names is already reported and
left out. A seed's load is never covered: `dbt-ol` reports no seed.

A scheduled query's job has the labels `data_source_id=scheduled_query` and
`dts_config_id`, the configuration it runs from, which names its job when the query
starts with no comment of its own (qedro#76's capture of 2026-12-14).
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import dataset_type_dataset, job_type_job

from warehouse_lineage import PRODUCER
from warehouse_lineage.snowflake import LEADING_COMMENT, at, read_events, read_rows

__all__ = ["Converted", "Reported", "convert", "read_reported", "read_rows"]

NAMESPACE = "bigquery"

#: Statements that write rows into, or define, the table `destination_table` names.
#: An `ALTER`, a `DROP` or a `CREATE SCHEMA` names a table or nothing and writes no row;
#: a `SCRIPT` is the parent of the jobs that do its work, each a row of its own.
WRITES = frozenset({
    "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE_TABLE",
    "CREATE_TABLE", "CREATE_TABLE_AS_SELECT", "CREATE_SNAPSHOT_TABLE",
    "CREATE_VIEW", "CREATE_MATERIALIZED_VIEW",
})  # fmt: skip
#: Jobs that are no query and write their destination: a load and a copy.
WRITING_JOBS = frozenset({"LOAD", "COPY"})
#: What the standard `datasetType` facet says of a table a statement created.
CREATES: Mapping[str, tuple[str, str | None]] = {
    "CREATE_VIEW": ("VIEW", None),
    "CREATE_MATERIALIZED_VIEW": ("VIEW", "MATERIALIZED"),
}

#: The comment dbt puts on every statement it runs; on BigQuery it comes first.
DBT_COMMENT = re.compile(r'^\s*/\*\s*(\{"app":\s*"dbt".*?\})\s*\*/', re.DOTALL)
#: dbt's node types whose jobs `dbt-ol` reports; it sends nothing for a seed's.
DBT_REPORTED = frozenset({"model", "test", "snapshot"})


def labels(row: dict) -> dict[str, str]:
    """A job's labels as a mapping; `JOBS` gives them as `[{key, value}]`."""
    return {label["key"]: label["value"] for label in row.get("labels") or []}


def dbt_node(text: str) -> str | None:
    """The dbt node a statement ran for, from the comment dbt starts it with."""
    if match := DBT_COMMENT.match(text):
        try:
            return json.loads(match.group(1)).get("node_id")
        except json.JSONDecodeError:
            return None
    return None


def job_name(row: dict) -> str:
    """dbt's node, else a leading comment, else the scheduled query's configuration,
    else the job id."""
    text = row.get("query") or ""
    if node := dbt_node(text):
        kind, _, rest = node.partition(".")
        name = rest.partition(".")[2] or rest  # the project's name is in the namespace
        return f"dbt.{kind}.{name.rsplit('.', 1)[0] if kind == 'test' else name}"
    if match := LEADING_COMMENT.match(text.split("\n", 1)[0]):
        return match.group(1)
    found = labels(row)
    if found.get("data_source_id") == "scheduled_query" and found.get("dts_config_id"):
        return f"bigquery.scheduled_query.{found['dts_config_id']}"
    return f"bigquery.job.{row['job_id']}"


def job_id(external: str) -> str:
    """The job id in an `externalQueryId`, `project:LOCATION.<job id>`, or as given."""
    return external.rpartition(":")[2].rpartition(".")[2]


@dataclass(frozen=True)
class Reported:
    """What OpenLineage events already sent say they cover."""

    #: Job ids from `externalQuery` facets.
    job_ids: frozenset[str] = frozenset()
    #: dbt invocations whose models or tests `dbt-ol` reported, from `dbt_run` facets.
    dbt_invocations: frozenset[str] = frozenset()

    def covers(self, row: dict) -> bool:
        """Whether these events already report the job in *row*: by its id, or as a
        model's or test's job in an invocation `dbt-ol` reported."""
        if row.get("job_id") in self.job_ids:
            return True
        node = dbt_node(row.get("query") or "")
        return bool(
            node
            and node.partition(".")[0] in DBT_REPORTED
            and labels(row).get("dbt_invocation_id") in self.dbt_invocations
        )


def read_reported(paths: Iterable) -> Reported:
    """What the OpenLineage events in *paths* report. Only a run with a `dbt_node` job
    facet names its invocation: `dbt-ol`'s parent run does so for a seed as well."""
    jobs: set[str] = set()
    invocations: set[str] = set()
    for event in read_events(paths):
        facets = event.get("run", {}).get("facets", {})
        if external := facets.get("externalQuery", {}).get("externalQueryId"):
            jobs.add(job_id(external))
        node = ((event.get("job") or {}).get("facets") or {}).get("dbt_node")
        if node and (invocation := (facets.get("dbt_run") or {}).get("invocation_id")):
            invocations.add(invocation)
    return Reported(frozenset(jobs), frozenset(invocations))


#: Nothing reported: the default when no events are given.
NOTHING = Reported()


@dataclass
class Converted:
    events: list[RunEvent] = field(default_factory=list)
    #: Destinations left out: a query's anonymous result table.
    results_not_tables: int = 0
    #: Jobs left out because another producer's events already report them.
    runs_reported: int = 0
    #: Jobs left out because they had not finished when the view was read.
    runs_unfinished: int = 0


def name(table: dict) -> str:
    return f"{table['project_id']}.{table['dataset_id']}.{table['table_id']}"


def anonymous(table: dict) -> bool:
    """A query's result table, in a hidden dataset: `_` and a hash, tables `anon…`."""
    return table["dataset_id"].startswith("_")


def facets_for(dataset_type: str, sub_type: str | None = None) -> dict:
    return {
        "datasetType": dataset_type_dataset.DatasetTypeDatasetFacet(
            datasetType=dataset_type, subType=sub_type, producer=PRODUCER
        )
    }


def convert(rows: Iterable[dict], reported: Reported = NOTHING) -> Converted:
    """Write one event for each finished job in *rows*.

    *reported* says what events already sent cover (`read_reported`); a job they cover
    is left out, so the same work is not counted twice.
    """
    out = Converted()
    for row in sorted(rows, key=lambda r: (r["creation_time"], r["job_id"])):
        if row.get("state") not in (None, "DONE"):
            out.runs_unfinished += 1
            continue
        if reported.covers(row):
            out.runs_reported += 1
            continue
        statement = row.get("statement_type")
        inputs: dict[str, tuple[str, str | None]] = {}
        for table in row.get("referenced_tables") or []:
            inputs[name(table)] = ("TABLE", None)
        for view in row.get("referenced_logical_views") or []:
            inputs[name(view)] = ("VIEW", None)
        outputs: dict[str, tuple[str, str | None]] = {}
        destination = row.get("destination_table")
        writes = statement in WRITES if statement else row.get("job_type") in WRITING_JOBS
        if destination and writes:
            if anonymous(destination):
                out.results_not_tables += 1
            else:
                outputs[name(destination)] = CREATES.get(statement or "", ("TABLE", None))
        # A DELETE or a MERGE reads the table it writes, to find the rows; as lineage
        # that is the table derived from itself, so only the write stays, as in the
        # Snowflake and Databricks converters.
        for written in outputs:
            inputs.pop(written, None)
        if not inputs and not outputs:
            continue
        facets = {
            "jobType": job_type_job.JobTypeJobFacet(
                processingType="BATCH",
                integration="BIGQUERY",
                jobType=statement or row.get("job_type") or "QUERY",
                producer=PRODUCER,
            )
        }
        failed = bool(row.get("error_result"))
        out.events.append(
            RunEvent(
                eventType=RunState.FAIL if failed else RunState.COMPLETE,
                eventTime=at(row.get("end_time") or row["creation_time"]).isoformat(),
                run=Run(runId=str(uuid.uuid5(uuid.NAMESPACE_URL, f"bigquery/{row['job_id']}"))),
                job=Job(namespace=NAMESPACE, name=job_name(row), facets=facets),
                inputs=[
                    InputDataset(namespace=NAMESPACE, name=n, facets=facets_for(*kind))
                    for n, kind in sorted(inputs.items())
                ],
                outputs=[
                    OutputDataset(namespace=NAMESPACE, name=n, facets=facets_for(*kind))
                    for n, kind in sorted(outputs.items())
                ],
                producer=PRODUCER,
            )
        )
    return out
