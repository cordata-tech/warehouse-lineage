"""Databricks' lineage table, as a workspace exported it, becomes OpenLineage runs."""

from __future__ import annotations

import json
from pathlib import Path

from openlineage.client.serde import Serde

from warehouse_lineage import PRODUCER
from warehouse_lineage.__main__ import main
from warehouse_lineage.databricks import convert, read_rows, reported_ids

CAPTURE = Path(__file__).parent / "fixtures" / "databricks-15.4-lineage" / "table_lineage.json"
HOST = "dbc-00000000-0000.cloud.databricks.com"
NS = f"databricks://{HOST}"


def captured():
    return convert(read_rows(CAPTURE), host=HOST)


def by_job(converted):
    return {event.job.name: event for event in converted.events}


def test_a_job_run_becomes_one_run_with_every_table_it_read_and_wrote():
    # Its fourth notebook exports the tags, so the tag views are among what it read.
    run = by_job(captured())["databricks.job.280990223188826"]
    assert sorted(d.name for d in run.inputs) == [
        "qedro_ws.fraud_curated.transactions_scored",
        "qedro_ws.fraud_raw.device_events",
        "qedro_ws.fraud_raw.transactions",
        "qedro_ws.information_schema.column_tags",
        "qedro_ws.information_schema.table_tags",
    ]
    # Its first notebook writes the raw tables, in rows with a target and no source.
    assert sorted(d.name for d in run.outputs) == [
        "qedro_ws.fraud_curated.scores_checked",
        "qedro_ws.fraud_curated.transactions_scored",
        "qedro_ws.fraud_raw.device_events",
        "qedro_ws.fraud_raw.transactions",
    ]


def test_tables_are_named_as_dbt_ol_names_them_on_databricks():
    for event in captured().events:
        for dataset in [*event.inputs, *event.outputs]:
            assert dataset.namespace == NS
            assert dataset.name.count(".") == 2, dataset.name


def test_a_row_writing_a_path_adds_no_dataset_and_is_counted():
    # The export notebook reads the tag views into paths, in two runs.
    converted = captured()
    assert converted.rows_not_tables == 4
    outputs = {d.name for event in converted.events for d in event.outputs}
    assert not any("/" in name for name in outputs)


def test_the_events_say_they_were_rebuilt_from_the_history():
    for event in captured().events:
        assert event.producer == PRODUCER
        assert event.eventType.value == "COMPLETE"


def test_converting_twice_gives_the_same_events():
    first = [Serde.to_json(e) for e in captured().events]
    assert first == [Serde.to_json(e) for e in captured().events]


def statement_row(statement_id, source, target, at="2026-12-09T18:11:50.000Z"):
    return {
        "statement_id": statement_id,
        "event_id": f"e-{statement_id}-{source}-{target}",
        "event_time": at,
        "source_table_full_name": source,
        "source_type": "TABLE" if source else None,
        "target_table_full_name": target,
        "target_type": "TABLE" if target else None,
    }


def test_a_statement_another_producer_reported_is_left_out(tmp_path):
    reported = tmp_path / "event.json"
    reported.write_text(
        json.dumps(
            {"run": {"facets": {"externalQuery": {"externalQueryId": "q-dbt", "source": NS}}}},
            indent=2,
        )
    )
    rows = [
        statement_row("q-dbt", "w.raw.customers", "w.acme.crm_customers"),
        statement_row("q-sql-editor", "w.acme.crm_customers", "w.bi.revenue_by_customer"),
    ]
    converted = convert(rows, host=HOST, reported=reported_ids([reported]))
    assert converted.runs_reported == 1
    assert [e.job.name for e in converted.events] == ["databricks.statement.q-sql-editor"]


def test_the_command_writes_one_event_per_line(tmp_path, capsys):
    out = tmp_path / "events.jsonl"
    assert main(["databricks", str(CAPTURE), "--host", HOST, "--out", str(out)]) == 0
    events = [json.loads(line) for line in out.read_text().splitlines()]
    assert len(events) == len(captured().events)
    assert "rows naming something other than a table" in capsys.readouterr().err


def test_a_time_written_by_a_sql_client_reads_as_one_written_by_spark():
    # The probe for qedro#76 exported its rows through the SQL connector, whose times
    # have a space where ISO 8601 has a T; the client refused them as event times.
    spark = statement_row("q1", "w.a.b", "w.a.c", at="2026-12-09T18:10:47.084Z")
    client = statement_row("q2", "w.a.b", "w.a.d", at="2026-12-09 18:10:47.084000+00:00")
    times = {e.job.name: e.eventTime for e in convert([spark, client], host=HOST).events}
    assert times["databricks.statement.q1"] == times["databricks.statement.q2"]
