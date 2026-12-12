# Snowflake: `dbt-ol`'s events beside a team's own statements in `ACCESS_HISTORY`

One morning's work on a Snowflake trial account (Enterprise, AWS EU Zurich), on
2026-12-12, for [qedro#76](https://github.com/cordata-tech/qedro/issues/76): the same
work as `databricks-sql-warehouse`, statement for statement. Real exports, not
hand-written.

**What ran:** qedro-lab's three seeds and four models, built and tested by `dbt-ol`
1.55.0 with dbt-core 1.12.7 and dbt-snowflake 1.12.5 (`dbt-ol seed`, `run`, `test`, `run`,
as in `snowflake-dbt-1.12`); then, through the Snowflake Python connector, what a team
does in a worksheet, each statement sent with a `-- qedro#76 <name>` comment and run with
the same text as the session's `QUERY_TAG`: a table `BI.REVENUE_BY_CUSTOMER` built from
two of the models, a `MERGE` refreshing it, a view `BI.TOP_CUSTOMERS` over it, a read of
the view, a `count(*)` of `RAW.CUSTOMERS`, and a `DELETE` of one customer from the table.

- `dbt-ol-events.jsonl`: the 26 events `dbt-ol` wrote, one per line in file-name order.
- `access_history.json`: `SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY` joined to
  `QUERY_HISTORY` for `QUERY_TYPE`, `QUERY_TEXT`, `QUERY_TAG`, `EXECUTION_STATUS` and
  `END_TIME`: the 41 statements from a minute before the first event that read, wrote or
  ran DDL on an object in the probe's database, exported about four hours later by
  `export.py account-usage` in the probe, a JSON array with VARIANT columns parsed from
  their JSON text, the session in UTC.

**What was replaced:** the account identifier, by `ACMEORG-AC00000`, in the events; the
export does not hold it. The user is the probe's service user, `PROBE_USER`. The seed
loads' query text holds qedro-lab's fictitious customers.

**What it shows**, each asserted in `tests/test_snowflake_sql_warehouse.py`:

- `QUERY_TAG` holds each statement's name, and `QUERY_TEXT` holds the statement without
  its leading comment, so on Snowflake a team names its work by the tag.
- The `count(*)` is not in `ACCESS_HISTORY` at all, presumably answered from the table's
  metadata without reading it; its query id is in the probe's log and nowhere here.
- A `DELETE` and a `MERGE` list the table they write among the objects they read.
- A read of the view names the view in `DIRECT_OBJECTS_ACCESSED` and its table in
  `BASE_OBJECTS_ACCESSED`; `CREATE VIEW` names the view only in `OBJECT_MODIFIED_BY_DDL`.
- dbt's seed creates each table with a `CREATE TABLE` before loading it, and the tags on
  `CRM_CUSTOMERS` are set by `ALTER_SET_TAG` statements naming the model's node.
- All 8 of `dbt-ol`'s `externalQueryId`s are `QUERY_ID`s here.
