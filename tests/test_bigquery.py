"""BigQuery's `INFORMATION_SCHEMA.JOBS` beside `dbt-ol`'s events (qedro#76).

The same work as the Snowflake and Databricks SQL warehouse captures, statement for
statement, with two scheduled queries before the erasure.
"""

from __future__ import annotations

import json
from pathlib import Path

from openlineage.client.serde import Serde

from warehouse_lineage.__main__ import main
from warehouse_lineage.bigquery import convert, read_reported, read_rows

CAPTURE = Path(__file__).parent / "fixtures" / "bigquery-jobs"


def jobs() -> list[dict]:
    return read_rows(CAPTURE / "jobs.json")


def converted():
    return convert(jobs(), reported=read_reported([CAPTURE / "dbt-ol-events.jsonl"]))


def by_job(result):
    found = {}
    for event in result.events:
        found.setdefault(event.job.name, []).append(event)
    return found


def names(datasets):
    return sorted(d.name.removeprefix("acme-probe.") for d in datasets)


def row(name: str) -> dict:
    [found] = [j for j in jobs() if (j.get("query") or "").startswith(f"-- qedro#76 {name}\n")]
    return found


def test_what_dbt_ol_reported_is_left_out_and_the_rest_is_converted():
    # The four models twice by job id, and the three tests by their invocation, which
    # dbt labels every job with and dbt-ol puts in each test's dbt_run facet.
    result = converted()
    assert result.runs_reported == 11
    assert sorted(n for n in by_job(result) if not n.startswith("bigquery.job.")) == [
        "qedro#76 dashboard_read",
        "qedro#76 erasure",
        "qedro#76 raw_count",
        "qedro#76 revenue_by_customer",
        "qedro#76 revenue_refresh",
        "qedro#76 scheduled_daily_revenue",
        "qedro#76 scheduled_revenue_snapshot",
        "qedro#76 top_customers",
    ]


def test_a_leading_comment_survives_in_the_query_and_names_the_work():
    # Unlike Snowflake's QUERY_TEXT, BigQuery keeps the comment the statement began with.
    assert row("erasure")["query"].startswith("-- qedro#76 erasure\n")
    [erasure] = by_job(converted())["qedro#76 erasure"]
    assert erasure.job.facets["jobType"].jobType == "DELETE"


def test_a_scheduled_query_is_marked_by_its_labels_and_writes_its_destination():
    snapshot = row("scheduled_revenue_snapshot")
    assert snapshot["job_id"].startswith("scheduled_query_")
    labels = {label["key"]: label["value"] for label in snapshot["labels"]}
    assert labels["data_source_id"] == "scheduled_query"
    assert labels["goog-bq-feature-type"] == "data_transfer_service"
    # A SELECT whose destination the transfer configuration names writes that table.
    [event] = by_job(converted())["qedro#76 scheduled_revenue_snapshot"]
    assert names(event.inputs) == ["bi.revenue_by_customer"]
    assert names(event.outputs) == ["bi.revenue_snapshot"]


def test_a_scheduled_query_without_a_comment_is_named_by_its_configuration():
    snapshot = row("scheduled_revenue_snapshot")
    bare = {**snapshot, "query": snapshot["query"].split("\n", 1)[1]}
    config = {label["key"]: label["value"] for label in snapshot["labels"]}["dts_config_id"]
    [event] = convert([bare]).events
    assert event.job.name == f"bigquery.scheduled_query.{config}"


def test_a_read_through_a_view_names_the_view_and_its_table_and_writes_nothing():
    [read] = by_job(converted())["qedro#76 dashboard_read"]
    assert names(read.inputs) == ["bi.revenue_by_customer", "bi.top_customers"]
    assert read.outputs == []
    types = {d.name.removeprefix("acme-probe."): d.facets["datasetType"].datasetType
             for d in read.inputs}  # fmt: skip
    assert types == {"bi.revenue_by_customer": "TABLE", "bi.top_customers": "VIEW"}
    # As INFORMATION_SCHEMA.TABLES says of the two.
    tables = {(t["table_schema"], t["table_name"]): t["table_type"]
              for t in read_rows(CAPTURE / "tables.json")}  # fmt: skip
    assert tables[("bi", "top_customers")] == "VIEW"
    assert tables[("bi", "revenue_by_customer")] == "BASE TABLE"


def test_a_view_created_is_written_from_its_table():
    [created] = by_job(converted())["qedro#76 top_customers"]
    assert created.job.facets["jobType"].jobType == "CREATE_VIEW"
    assert names(created.inputs) == ["bi.revenue_by_customer"]
    assert [(d.name, d.facets["datasetType"].datasetType) for d in created.outputs] == [
        ("acme-probe.bi.top_customers", "VIEW")
    ]


def test_an_erasure_writes_its_table_without_reading_itself():
    # JOBS lists the table a DELETE or MERGE writes among the tables it referenced too.
    assert [t["table_id"] for t in row("erasure")["referenced_tables"]] == ["revenue_by_customer"]
    assert row("erasure")["dml_statistics"]["deleted_row_count"] == 1
    [erasure] = by_job(converted())["qedro#76 erasure"]
    assert names(erasure.outputs) == ["bi.revenue_by_customer"]
    assert erasure.inputs == []
    [refresh] = by_job(converted())["qedro#76 revenue_refresh"]
    assert refresh.job.facets["jobType"].jobType == "MERGE"
    assert names(refresh.inputs) == ["acme.billing_invoices", "acme.crm_customers"]
    assert names(refresh.outputs) == ["bi.revenue_by_customer"]


def test_a_query_result_table_adds_no_dataset_and_is_counted():
    # dashboard_read and raw_count each got an anonymous table for their result.
    assert row("raw_count")["destination_table"]["dataset_id"].startswith("_")
    result = converted()
    assert result.results_not_tables == 2
    [count] = by_job(result)["qedro#76 raw_count"]
    assert names(count.inputs) == ["raw.customers"]
    assert count.outputs == []


def test_a_seed_dbt_ol_does_not_report_stays_in_as_a_load():
    loads = [e for n, es in by_job(converted()).items() if n.startswith("bigquery.job.")
             for e in es]  # fmt: skip
    assert sorted(names(e.outputs)[0] for e in loads) == [
        "raw.consent_events",
        "raw.customers",
        "raw.orders",
    ]
    assert {e.job.facets["jobType"].jobType for e in loads} == {"LOAD"}
    assert all(e.inputs == [] for e in loads)


def test_an_alter_by_dbt_writes_nothing():
    # dbt's seed runs ALTER TABLE on each table it loaded; that changes no row.
    alters = [j for j in jobs() if j.get("statement_type") == "ALTER_TABLE"]
    assert len(alters) == 3
    assert convert(alters).events == []


def test_who_ran_a_job_stays_out_of_the_events():
    users = {j["user_email"] for j in jobs()}
    assert users == {"qedro-probe@acme-probe.iam.gserviceaccount.com"}
    events = "".join(Serde.to_json(e) for e in converted().events)
    assert "qedro-probe@" not in events


def test_converting_twice_gives_the_same_events():
    first = [Serde.to_json(e) for e in converted().events]
    assert first == [Serde.to_json(e) for e in converted().events]


def test_an_unfinished_job_is_left_out_and_counted():
    running = {**row("erasure"), "state": "RUNNING"}
    result = convert([running])
    assert result.events == []
    assert result.runs_unfinished == 1


def test_a_failed_job_is_a_failed_run():
    failed = {**row("erasure"), "error_result": {"reason": "notFound", "message": "gone"}}
    [event] = convert([failed]).events
    assert event.eventType.value == "FAIL"


def test_an_event_says_when_its_job_ended():
    [erasure] = by_job(converted())["qedro#76 erasure"]
    assert erasure.eventTime.startswith(row("erasure")["end_time"][:19].replace(" ", "T"))


def test_the_command_writes_one_event_per_line(tmp_path, capsys):
    out = tmp_path / "events.jsonl"
    args = ["bigquery", str(CAPTURE / "jobs.json"),
            "--reported", str(CAPTURE / "dbt-ol-events.jsonl"), "--out", str(out)]  # fmt: skip
    assert main(args) == 0
    lines = out.read_text().splitlines()
    assert len(lines) == 11
    assert all(json.loads(line)["job"]["namespace"] == "bigquery" for line in lines)
    assert "11 runs written; 11 left out as already reported" in capsys.readouterr().err
