# BigQuery: `dbt-ol`'s events beside a team's own jobs in `INFORMATION_SCHEMA.JOBS`

One evening's work in a BigQuery project with billing enabled, EU multi-region, on
2026-12-14, for [qedro#76](https://github.com/cordata-tech/qedro/issues/76): the same
work as `snowflake-sql-warehouse` and `databricks-sql-warehouse`, statement for statement,
with two scheduled queries before the erasure. Real exports, not hand-written. Every job
ran as a service account, `qedro-probe`, signed in through Application Default
Credentials.

**What ran:** qedro-lab's three seeds and four models, built and tested by `dbt-ol`
1.55.0 with dbt-core 1.12.7 and dbt-bigquery 1.12.4 (`dbt-ol seed`, `run`, `test`, `run`);
the models are the lab's with GoogleSQL's `cast()` for `::`. Then, through the BigQuery
Python client, each statement starting with a `-- qedro#76 <name>` comment and carrying
the job labels `qedro_probe=76` and `statement=<name>`: a dataset `bi`, a table
`bi.revenue_by_customer` built from two of the models, a `MERGE` refreshing it, a view
`bi.top_customers` over it, a read of the view, and a `count(*)` of `raw.customers`. Then
two scheduled queries, created through the Data Transfer API with automatic runs off and
each run once by hand: `daily_revenue`, a `CREATE OR REPLACE TABLE`, and
`revenue_snapshot`, a `SELECT` whose destination the configuration names, copying
`revenue_by_customer`. Last, a `DELETE` of customer `C0001` from `revenue_by_customer`.

- `jobs.json`: `region-eu.INFORMATION_SCHEMA.JOBS_BY_PROJECT`, the 26 jobs created from a
  minute before `dbt-ol`'s first event, exported straight after by `probe.py export` in
  `cordata/bigquery-dbt-probe`, a JSON array with timestamps as the client returns them.
  The export's own queries, labelled `qedro_probe=export`, and the jobs of an earlier
  attempt that failed on a model's cast are left out.
- `dbt-ol-events.jsonl`: the 26 events `dbt-ol` wrote, one per line in file-name order.
- `tables.json`: `region-eu.INFORMATION_SCHEMA.TABLES` for the datasets `acme`, `raw` and
  `bi`, with each table's `table_type` and DDL.

**What was replaced:** the project id, by `acme-probe`, everywhere it occurs, which also
replaces it in the service account's address; `probe.py`'s `scrub.py` wrote the three
files. Nothing else was changed. The seed loads' rows hold qedro-lab's fictitious
customers, and the queries hold no data.

**What it shows**, each asserted in `tests/test_bigquery.py`:

- `query` keeps the comment a statement started with, unlike Snowflake's `QUERY_TEXT`.
- A scheduled query's job has a job id starting `scheduled_query_` and the labels
  `data_source_id=scheduled_query`, `goog-bq-feature-type=data_transfer_service`,
  `dts_config_id` and `dts_run_id`.
- A read of the view lists the table in `referenced_tables` and the view in
  `referenced_logical_views`; `TABLES` gives the view `table_type = VIEW`.
- A `DELETE` and a `MERGE` list the table they write among the tables they referenced,
  and `dml_statistics` gives the `DELETE`'s `deleted_row_count`, 1.
- A plain `SELECT` writes its result to an anonymous table in a dataset whose name
  begins with `_`.
- dbt labels every job it runs `dbt_invocation_id`, and starts every statement with its
  comment naming the node; dbt's seed loads with `LOAD` jobs that carry neither, then
  runs an `ALTER TABLE` on each table.
- All 8 of `dbt-ol`'s `externalQueryId`s, `acme-probe:EU.<job id>`, are jobs here, and
  the three tests' jobs carry the invocation id `dbt-ol` gives in their `dbt_run` facet.
