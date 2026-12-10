A Databricks SQL warehouse's own history of one day's work, with the OpenLineage `dbt-ol`
sent for part of it, captured on 2026-12-09 for qedro#76. Not hand-written.

**What ran**, in a Databricks Free Edition workspace on its serverless SQL warehouse:
qedro-lab's three seeds and four models, built and tested by `dbt-ol` 1.55.0 with dbt-core
1.12.6 and dbt-databricks 1.13.0; then, through the Databricks SQL connector, what a team
does in the SQL editor, each statement starting with a `-- qedro#76 <name>` comment: a
table built from two models (`revenue_by_customer`), a `MERGE` refreshing it, a view over it
(`top_customers`), a read of the view, a read of `raw.customers`, and a `DELETE` erasing
customer `C0001` from the table. The probe is `cordata/databricks-dbt-probe`
(`run.sh`, then `warehouse_probe.py work` and, the next morning, `warehouse_probe.py
export`); its `scrub_system.py` wrote these files.

- `table_lineage.jsonl`: the rows of `system.access.table_lineage` for catalog `workspace`
  from an hour before the first statement, 28 rows, exported through the SQL connector.
- `query_history.jsonl`: the rows of `system.query.history` from the same time, 33
  statements, keeping only `statement_id`, `statement_type`, `statement_text`,
  `client_application`, `start_time`, `end_time`, `execution_status`, `query_source`,
  `query_tags` and `workspace_id`.
- `dbt-ol-events.jsonl`: the 16 events `dbt-ol` wrote for the seed, run and test, one per
  line.

**What was replaced**, with the stand-ins qedro's Databricks fixtures use: the user's
email by `erika.mustermann@acme.example`, the workspace host by
`dbc-00000000-0000.cloud.databricks.com`, the workspace id by `1111111111111111`, and the
account and metastore ids by `00000000-0000-0000-0000-000000000001` and `…0002`. The seed
data's customers are the lab's fictitious ones and were kept. Statement, invocation and
event ids are as captured.

**What it shows**, each asserted in `tests/test_sql_warehouse.py`:

- A statement on a SQL warehouse has no `entity_type`; its rows share a `statement_id`.
- `dbt-ol`'s `externalQueryId` is the statement that built the table for three of the four
  models. For `crm_customers` it is the `ALTER TABLE … SET TAGS` that ran last, which
  dbt-databricks runs to apply the model's Unity Catalog tags, so leaving out what
  `dbt-ol` reported by statement id alone converts that model again.
- Every statement dbt runs carries a comment with its `invocation_id`, which `dbt-ol`'s
  `dbt_run` facet also carries, and `query_tags` naming the model and what it
  materialises.
- `dbt-ol` reports no seed, so the seeds' loads are in the history alone.
- The read of the view has a row from `revenue_by_customer` to `top_customers`, the same
  shape as creating the view; only `statement_type` `SELECT` tells them apart.
- The `DELETE` is a row with a target and no source; `statement_type` says what it did.
