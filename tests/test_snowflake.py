"""Snowflake's ACCESS_HISTORY beside the `dbt-ol` events of the same run (qedro#76, #78)."""

from __future__ import annotations

import json
from pathlib import Path

from openlineage.client.serde import Serde

from warehouse_lineage import PRODUCER
from warehouse_lineage.__main__ import main
from warehouse_lineage.snowflake import convert, read_reported, read_rows

CAPTURE = Path(__file__).parent / "fixtures" / "snowflake-dbt-1.12"
ACCOUNT = "ACMEORG-AC00000"
NS = f"snowflake://{ACCOUNT}"


def rows():
    return read_rows(CAPTURE / "access_history.json")


def reported():
    return read_reported([CAPTURE / "dbt-ol-events.jsonl"])


def converted(with_reported=True):
    return convert(rows(), account=ACCOUNT, **({"reported": reported()} if with_reported else {}))


def by_job(result):
    found = {}
    for event in result.events:
        found.setdefault(event.job.name, []).append(event)
    return found


def names(datasets):
    return sorted(d.name for d in datasets)


def test_each_statement_becomes_one_run():
    result = converted(with_reported=False)
    assert len(result.events) == 14
    assert sorted({n: len(e) for n, e in by_job(result).items()}.items()) == [
        ("dbt.model.billing_invoices", 2),
        ("dbt.model.crm_consent_state", 2),
        ("dbt.model.crm_customer_segments", 2),
        ("dbt.model.crm_customers", 2),
        ("dbt.seed.consent_events", 1),
        ("dbt.seed.customers", 1),
        ("dbt.seed.orders", 1),
        ("dbt.test.not_null_crm_customers_customer_id", 1),
        ("dbt.test.not_null_crm_customers_email", 1),
        ("dbt.test.unique_crm_customers_customer_id", 1),
    ]


def test_what_dbt_ol_reported_is_left_out_and_the_seed_loads_stay_in():
    # The eight model builds by the query id dbt-ol gave each one; the three tests,
    # which have none, by starting inside the invocation dbt-ol reported them in.
    result = converted()
    assert result.runs_reported == 11
    assert sorted(by_job(result)) == [
        "dbt.seed.consent_events",
        "dbt.seed.customers",
        "dbt.seed.orders",
    ]
    [customers] = by_job(result)["dbt.seed.customers"]
    assert names(customers.outputs) == ["ACME_PROBE.RAW.CUSTOMERS"]
    assert customers.inputs == []
    assert customers.job.facets["jobType"].jobType == "INSERT"


def test_a_test_outside_any_reported_invocation_stays_in(tmp_path):
    # Only the run invocations' events: the tests ran in another, which is left out.
    events = [
        json.loads(line) for line in (CAPTURE / "dbt-ol-events.jsonl").read_text().splitlines()
    ]
    tests = {
        e["run"]["facets"]["parent"]["run"]["runId"]
        for e in events
        if e["job"]["name"].endswith(".test")
    }

    def parent(event):
        return event["run"]["facets"].get("parent", {}).get("run", {}).get("runId")

    kept = [e for e in events if e["run"]["runId"] not in tests and parent(e) not in tests]
    path = tmp_path / "without-tests.jsonl"
    path.write_text("".join(json.dumps(e) + "\n" for e in kept))
    result = convert(rows(), account=ACCOUNT, reported=read_reported([path]))
    assert sorted(n for n in by_job(result) if n.startswith("dbt.test.")) == [
        "dbt.test.not_null_crm_customers_customer_id",
        "dbt.test.not_null_crm_customers_email",
        "dbt.test.unique_crm_customers_customer_id",
    ]


def test_tables_are_named_as_snowflake_names_them_and_resolve_to_dbt_ol_s():
    # dbt-ol spells the schema and table as the dbt project does; Snowflake stores an
    # unquoted identifier upper-cased. A reader resolves both the same way (qedro#85).
    ours = {d.name for e in converted(with_reported=False).events for d in (*e.inputs, *e.outputs)}
    assert "ACME_PROBE.ACME.CRM_CUSTOMERS" in ours
    assert all(name == name.upper() for name in ours)
    events = [
        json.loads(line) for line in (CAPTURE / "dbt-ol-events.jsonl").read_text().splitlines()
    ]
    theirs = {
        (d["namespace"], d["name"])
        for e in events
        for d in (*e.get("inputs", []), *e.get("outputs", []))
    }
    assert {ns for ns, _ in theirs} == {NS}
    assert {name.upper() for _, name in theirs} <= ours


def test_a_model_build_reads_its_sources_and_writes_its_table():
    [first, second] = by_job(converted(with_reported=False))["dbt.model.billing_invoices"]
    for build in (first, second):
        assert names(build.inputs) == ["ACME_PROBE.ACME.CRM_CUSTOMERS", "ACME_PROBE.RAW.ORDERS"]
        assert names(build.outputs) == ["ACME_PROBE.ACME.BILLING_INVOICES"]
        assert build.job.facets["jobType"].jobType == "CREATE_TABLE_AS_SELECT"
        assert {d.facets["datasetType"].datasetType for d in build.outputs} == {"TABLE"}


def test_a_dbt_test_reads_and_writes_nothing():
    [test] = by_job(converted(with_reported=False))["dbt.test.unique_crm_customers_customer_id"]
    assert names(test.inputs) == ["ACME_PROBE.ACME.CRM_CUSTOMERS"]
    assert test.outputs == []


def test_who_ran_a_statement_stays_out_of_the_events():
    assert {row["USER_NAME"] for row in rows()} == {"PROBE_USER"}
    text = "".join(Serde.to_json(e) for e in converted(with_reported=False).events)
    assert "PROBE_USER" not in text


def test_the_events_say_they_were_rebuilt_from_the_history():
    for event in converted(with_reported=False).events:
        assert event.producer == PRODUCER
        assert event.eventType.value == "COMPLETE"
        assert event.job.namespace == NS


def test_converting_twice_gives_the_same_events():
    first = [Serde.to_json(e) for e in converted().events]
    assert first == [Serde.to_json(e) for e in converted().events]


def statement(query_id, text="select 1", **columns):
    return {"QUERY_ID": query_id, "QUERY_START_TIME": "2026-12-12 10:23:00.000000+00:00",
            "QUERY_TEXT": text, "QUERY_TAG": "", **columns}  # fmt: skip


def obj(name, domain="Table", **more):
    return {"objectName": name, "objectDomain": domain, **more}


def test_an_object_that_is_not_a_table_adds_no_dataset_and_is_counted():
    load = statement(
        "q-copy",
        "copy into DB.RAW.T from @DB.RAW.STAGE",
        QUERY_TYPE="COPY",
        DIRECT_OBJECTS_ACCESSED=[obj("DB.RAW.STAGE", "Stage")],
        OBJECTS_MODIFIED=[obj("DB.RAW.T")],
    )
    result = convert([load], account=ACCOUNT)
    assert result.objects_not_tables == 1
    [event] = result.events
    assert event.inputs == []
    assert names(event.outputs) == ["DB.RAW.T"]


def test_a_view_created_says_it_is_a_view_and_a_drop_writes_nothing():
    created = statement(
        "q-view",
        "-- top customers\ncreate view DB.BI.TOP as select * from DB.BI.REVENUE",
        QUERY_TYPE="CREATE_VIEW",
        OBJECT_MODIFIED_BY_DDL=obj("DB.BI.TOP", "View", operationType="CREATE"),
    )
    dropped = statement(
        "q-drop",
        "drop table DB.BI.OLD",
        QUERY_TYPE="DROP",
        OBJECT_MODIFIED_BY_DDL=obj("DB.BI.OLD", operationType="DROP"),
    )
    [event] = convert([created, dropped], account=ACCOUNT).events
    assert event.job.name == "top customers"
    assert [(d.name, d.facets["datasetType"].datasetType) for d in event.outputs] == [
        ("DB.BI.TOP", "VIEW")
    ]


def test_a_query_tag_names_the_work():
    tagged = statement(
        "q-tag",
        "-- a comment\ndelete from DB.BI.REVENUE where id = 1",
        QUERY_TAG="nightly erasure",
        QUERY_TYPE="DELETE",
        OBJECTS_MODIFIED=[obj("DB.BI.REVENUE")],
    )
    [event] = convert([tagged], account=ACCOUNT).events
    assert event.job.name == "nightly erasure"


def test_the_command_writes_one_event_per_line(tmp_path, capsys):
    out = tmp_path / "events.jsonl"
    args = ["snowflake", str(CAPTURE / "access_history.json"), "--account", ACCOUNT,
            "--reported", str(CAPTURE / "dbt-ol-events.jsonl"), "--out", str(out)]  # fmt: skip
    assert main(args) == 0
    assert len(out.read_text().splitlines()) == 3
    assert "3 runs written; 11 left out as already reported" in capsys.readouterr().err
