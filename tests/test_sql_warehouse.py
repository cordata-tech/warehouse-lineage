"""A Databricks SQL warehouse's history beside the `dbt-ol` events of the same work (qedro#76)."""

from __future__ import annotations

from pathlib import Path

from warehouse_lineage.databricks import (
    convert,
    read_history,
    read_reported,
    read_rows,
    reported_ids,
)

CAPTURE = Path(__file__).parent / "fixtures" / "databricks-sql-warehouse"
HOST = "dbc-00000000-0000.cloud.databricks.com"


def converted(history=True, reported=True):
    return convert(
        read_rows(CAPTURE / "table_lineage.jsonl"),
        host=HOST,
        reported=read_reported([CAPTURE / "dbt-ol-events.jsonl"]) if reported else frozenset(),
        history=read_history(CAPTURE / "query_history.jsonl") if history else None,
    )


def by_job(result):
    found = {}
    for event in result.events:
        found.setdefault(event.job.name, []).append(event)
    return found


def names(datasets):
    return sorted(d.name.removeprefix("workspace.") for d in datasets)


def written(result):
    return {d.name.removeprefix("workspace.") for e in result.events for d in e.outputs}


def test_what_dbt_ol_reported_is_left_out_and_the_rest_is_converted():
    result = converted()
    assert sorted(by_job(result)) == [
        "dbt.seed.consent_events",
        "dbt.seed.customers",
        "dbt.seed.orders",
        "qedro#76 dashboard_read",
        "qedro#76 erasure",
        "qedro#76 raw_count",
        "qedro#76 revenue_by_customer",
        "qedro#76 revenue_refresh",
        "qedro#76 top_customers",
    ]
    assert not written(result) & {
        "acme.crm_customers",
        "acme.billing_invoices",
        "acme.crm_consent_state",
        "acme.crm_customer_segments",
    }


def test_a_model_whose_query_id_dbt_ol_gave_wrong_is_not_counted_twice():
    # dbt-ol gives crm_customers the id of the ALTER TABLE … SET TAGS that ran last,
    # not of the CREATE that built it, so the statement id alone converts it again.
    by_query_id = convert(
        read_rows(CAPTURE / "table_lineage.jsonl"),
        host=HOST,
        reported=reported_ids([CAPTURE / "dbt-ol-events.jsonl"]),
    )
    assert "acme.crm_customers" in written(by_query_id)
    assert "acme.crm_customers" not in written(converted())


def test_a_seed_dbt_ol_does_not_report_stays_in():
    seeds = by_job(converted())["dbt.seed.customers"]
    assert [names(e.outputs) for e in seeds] == [["raw.customers"], ["raw.customers"]]


def test_a_read_through_a_view_writes_nothing():
    # The lineage row has the view's table as its source and the view as its target,
    # the same shape as creating the view; the history says it was a SELECT.
    [read] = by_job(converted())["qedro#76 dashboard_read"]
    assert names(read.inputs) == ["bi.revenue_by_customer", "bi.top_customers"]
    assert read.outputs == []
    [without] = [
        e
        for e in converted(history=False).events
        if e.job.name.endswith("05f8-1a46-896b-7e060f1a07e5")
    ]
    assert names(without.outputs) == ["bi.top_customers"]


def test_a_view_says_it_is_a_view():
    # A view stores no rows, so a reader working out where erased data still lives has
    # to know which datasets are views; the lineage row says so, and so does the event.
    def types(event):
        return {
            d.name.removeprefix("workspace."): d.facets["datasetType"].datasetType
            for d in (*event.inputs, *event.outputs)
        }

    jobs = by_job(converted())
    [created] = jobs["qedro#76 top_customers"]
    assert types(created) == {"bi.revenue_by_customer": "TABLE", "bi.top_customers": "VIEW"}
    [read] = jobs["qedro#76 dashboard_read"]
    assert types(read) == {"bi.revenue_by_customer": "TABLE", "bi.top_customers": "VIEW"}


def test_an_erasure_says_it_was_a_delete():
    [erasure] = by_job(converted())["qedro#76 erasure"]
    assert erasure.job.facets["jobType"].jobType == "DELETE"
    assert names(erasure.outputs) == ["bi.revenue_by_customer"]
    assert erasure.inputs == []


def test_a_team_names_its_work_with_a_leading_comment():
    [refresh] = by_job(converted())["qedro#76 revenue_refresh"]
    assert refresh.job.facets["jobType"].jobType == "MERGE"
    assert names(refresh.inputs) == ["acme.billing_invoices", "acme.crm_customers"]
