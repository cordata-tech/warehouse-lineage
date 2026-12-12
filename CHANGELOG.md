# Changelog

## Unreleased

- `warehouse-lineage snowflake` writes OpenLineage events from an export of
  `ACCOUNT_USAGE.ACCESS_HISTORY` joined to `QUERY_HISTORY`: one run per statement, tables
  named as Snowflake stores them in the namespace `dbt-ol` gives, each with its
  `datasetType` and its statement's type in `jobType`, and with `--reported` the models
  and tests `dbt-ol` already sent left out, by query id and by invocation (qedro#76).
- A `DELETE` or `MERGE` on Snowflake no longer reads as deriving its table from itself:
  `ACCESS_HISTORY` lists the table it writes among what it read, and that read is left
  out.

## 0.1.0 — 2026-12-10

The first release.

- `warehouse-lineage databricks` writes OpenLineage events from an export of
  `system.access.table_lineage`: one run per run of a job, notebook or statement, tables
  named as `dbt-ol` names them, and statements another producer already reported left
  out with `--reported`.
- `--query-history` reads an export of `system.query.history`: a `SELECT` through a view no
  longer reads as a write to it, each job carries its statement's type in the `jobType`
  facet and a name from dbt's tags or a leading comment, and `--reported` also leaves out
  the models and tests of every dbt invocation `dbt-ol` reported.
- An event time written by a SQL client, with a space for the `T`, is read as Spark's is.
- Every table and view carries the standard `datasetType` facet (`TABLE` or `VIEW`, a
  materialised view as `VIEW` with `subType` `MATERIALIZED`), so a reader can tell that a
  view stores no rows of its own.
