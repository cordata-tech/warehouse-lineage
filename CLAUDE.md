# warehouse-lineage — working notes

@AGENTS.md

The rules above bind every contributor and agent. What follows is the maintainer's
working context.

- **Why it exists:** qedro#76. qedro reads OpenLineage and stays a reader, so the work a
  warehouse runs without emitting lineage is converted here, as a separate tool, the way
  `art30-emit` is separate. Databricks first, from `system.access.table_lineage`;
  Snowflake second, from `ACCOUNT_USAGE.ACCESS_HISTORY` with `QUERY_HISTORY`.
- **Captures** come from `~/dev/cordata/databricks-dbt-probe` (`warehouse_probe.py`) and
  `~/dev/cordata/databricks-lineage-probe`. Scrub account, metastore and workspace ids and
  user emails before a capture becomes a fixture, as qedro's fixtures do.
- **Commit identity is `laszlo@cordata.tech`, signed**, with no assistant commit trailers.
  `jj` is colocated with git. The maintainer commits to `main` directly; outside
  contributors use pull requests.
- **Public and Apache-2.0 from the first commit** (qedro#76), so anything committed is
  public once pushed. **Pushing a `v*` tag publishes to PyPI** through trusted publishing,
  once a trusted publisher is set up there; `workflow_dispatch` on `release.yml` is the
  dry run.
