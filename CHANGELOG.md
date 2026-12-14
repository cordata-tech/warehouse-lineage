# Changelog

## Unreleased

## 0.3.0 — 2026-12-14

BigQuery.

- `warehouse-lineage bigquery` writes OpenLineage events from an export of
  `INFORMATION_SCHEMA.JOBS_BY_PROJECT`: one run per finished job, tables named
  `project.dataset.table` in namespace `bigquery` as `dbt-ol` gives them, a view read
  through named beside its table, and a scheduled query's job named from its comment or
  its configuration. With `--reported`, the models `dbt-ol` sent are left out by job id
  and its tests by dbt invocation (qedro#76). A query's anonymous result table and a job
  still running are left out and counted.

## 0.2.0 — 2026-12-12

Snowflake.

- `warehouse-lineage snowflake` writes OpenLineage events from an export of
  `ACCOUNT_USAGE.ACCESS_HISTORY` joined to `QUERY_HISTORY`: one run per statement, tables
  named as Snowflake stores them in the namespace `dbt-ol` gives, each with its
  `datasetType` and its statement's type in `jobType`, and with `--reported` the models
  and tests `dbt-ol` already sent left out, by query id and by invocation (qedro#76).
  `ACCESS_HISTORY` lists the table a `DELETE` or `MERGE` writes among what it read; that
  read is left out, so a table is not its own input.
- A job is named from dbt's node, else the session's `QUERY_TAG`, else a leading comment;
  Snowflake recorded statements sent through its Python connector without their leading
  comments, so the README says to name work with `QUERY_TAG`.
- The README says what the warehouses and the existing tools already do with lineage,
  and how this tool differs.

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
