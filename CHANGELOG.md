# Changelog

## Unreleased

- `warehouse-lineage databricks` writes OpenLineage events from an export of
  `system.access.table_lineage`: one run per run of a job, notebook or statement, tables
  named as `dbt-ol` names them, and statements another producer already reported left
  out with `--reported`.
