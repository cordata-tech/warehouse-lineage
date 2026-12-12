"""Snowflake's history of a team's own statements beside `dbt-ol`'s events (qedro#76).

The same work as the Databricks SQL warehouse capture, statement for statement, so the
two converters can be held to the same runs.
"""

from __future__ import annotations

from pathlib import Path

from warehouse_lineage.snowflake import convert, read_reported, read_rows

CAPTURE = Path(__file__).parent / "fixtures" / "snowflake-sql-warehouse"
ACCOUNT = "ACMEORG-AC00000"


def converted():
    return convert(
        read_rows(CAPTURE / "access_history.json"),
        account=ACCOUNT,
        reported=read_reported([CAPTURE / "dbt-ol-events.jsonl"]),
    )


def by_job(result):
    found = {}
    for event in result.events:
        found.setdefault(event.job.name, []).append(event)
    return found


def names(datasets):
    return sorted(d.name.removeprefix("ACME_PROBE.") for d in datasets)


def test_what_dbt_ol_reported_is_left_out_and_the_rest_is_converted():
    # The models and tests by query id and invocation, and the tag statements dbt runs
    # after building crm_customers, which name its node, with them.
    result = converted()
    assert result.runs_reported == 15
    assert sorted(by_job(result)) == [
        "dbt.seed.consent_events",
        "dbt.seed.customers",
        "dbt.seed.orders",
        "qedro#76 dashboard_read",
        "qedro#76 erasure",
        "qedro#76 revenue_by_customer",
        "qedro#76 revenue_refresh",
        "qedro#76 top_customers",
    ]


def test_the_query_tag_names_the_work_and_a_leading_comment_does_not_survive():
    # The probe sent each statement as `-- qedro#76 <name>` and set QUERY_TAG to the same
    # text; Snowflake kept the tag and recorded the statement without the comment.
    rows = [r for r in read_rows(CAPTURE / "access_history.json") if r["QUERY_TAG"]]
    assert {r["QUERY_TAG"] for r in rows} >= {"qedro#76 erasure", "qedro#76 dashboard_read"}
    assert not any(r["QUERY_TEXT"].lstrip().startswith("--") for r in rows)


def test_a_count_snowflake_answers_from_metadata_leaves_no_row():
    # `SELECT count(*) FROM RAW.CUSTOMERS` ran (the probe's raw_count) and is absent.
    assert "qedro#76 raw_count" not in {
        r["QUERY_TAG"] for r in read_rows(CAPTURE / "access_history.json")
    }


def test_a_seed_dbt_ol_does_not_report_stays_in():
    seeds = by_job(converted())["dbt.seed.customers"]
    assert [(e.job.facets["jobType"].jobType, names(e.outputs)) for e in seeds] == [
        ("CREATE_TABLE", ["RAW.CUSTOMERS"]),
        ("INSERT", ["RAW.CUSTOMERS"]),
    ]


def test_a_read_through_a_view_names_the_view_and_its_table_and_writes_nothing():
    [read] = by_job(converted())["qedro#76 dashboard_read"]
    assert names(read.inputs) == ["BI.REVENUE_BY_CUSTOMER", "BI.TOP_CUSTOMERS"]
    assert read.outputs == []
    types = {d.name.removeprefix("ACME_PROBE."): d.facets["datasetType"].datasetType
             for d in read.inputs}  # fmt: skip
    assert types == {"BI.REVENUE_BY_CUSTOMER": "TABLE", "BI.TOP_CUSTOMERS": "VIEW"}


def test_a_view_created_is_written_from_its_table():
    [created] = by_job(converted())["qedro#76 top_customers"]
    assert created.job.facets["jobType"].jobType == "CREATE_VIEW"
    assert names(created.inputs) == ["BI.REVENUE_BY_CUSTOMER"]
    assert [(d.name, d.facets["datasetType"].datasetType) for d in created.outputs] == [
        ("ACME_PROBE.BI.TOP_CUSTOMERS", "VIEW")
    ]


def test_an_erasure_writes_its_table_without_reading_itself():
    # ACCESS_HISTORY lists the table a DELETE or MERGE writes among what it read too.
    [erasure] = by_job(converted())["qedro#76 erasure"]
    assert erasure.job.facets["jobType"].jobType == "DELETE"
    assert names(erasure.outputs) == ["BI.REVENUE_BY_CUSTOMER"]
    assert erasure.inputs == []
    [refresh] = by_job(converted())["qedro#76 revenue_refresh"]
    assert refresh.job.facets["jobType"].jobType == "MERGE"
    assert names(refresh.inputs) == ["ACME.BILLING_INVOICES", "ACME.CRM_CUSTOMERS"]
    assert names(refresh.outputs) == ["BI.REVENUE_BY_CUSTOMER"]


def test_schemas_and_tags_add_no_dataset_and_are_counted():
    assert converted().objects_not_tables == 15


def test_an_event_says_when_its_statement_ended():
    [erasure] = by_job(converted())["qedro#76 erasure"]
    [row] = [r for r in read_rows(CAPTURE / "access_history.json")
             if r["QUERY_TAG"] == "qedro#76 erasure"]  # fmt: skip
    assert erasure.eventTime.startswith(row["END_TIME"][:19].replace(" ", "T"))
