# warehouse-lineage

Writes OpenLineage events from the history a warehouse keeps about its own queries, for
the work that runs inside the warehouse and so emits no OpenLineage: statements from a
SQL editor or a BI tool, scheduled queries, and jobs on compute where no listener can be
installed. The events go to a file, from which anything that reads OpenLineage can take
them: Marquez, or [qedro](https://github.com/cordata-tech/qedro), which builds a GDPR
Art. 30 record from lineage and is why this tool exists
([qedro#76](https://github.com/cordata-tech/qedro/issues/76)).

It is pre-alpha, and reads Databricks' history, Snowflake's since 0.2.0, and BigQuery's
in the next release.

```console
$ pipx install warehouse-lineage
```

## Databricks

The input is an export of `system.access.table_lineage`, one row per line, as Spark's
JSON writer or a SQL client writes it. The tool needs read access to that table, and
writes nothing to the workspace.

On the rows captured for qedro#73, in `tests/fixtures/databricks-15.4-lineage`:

```console
$ warehouse-lineage databricks tests/fixtures/databricks-15.4-lineage/table_lineage.json \
    --host dbc-00000000-0000.cloud.databricks.com --out events.jsonl
2 runs written; 0 left out as already reported; 4 rows naming something other than a table or view left out
```

With the query history and the events `dbt-ol` wrote for the same work, on the capture in
`tests/fixtures/databricks-sql-warehouse`:

```console
$ warehouse-lineage databricks table_lineage.jsonl --host dbc-00000000-0000.cloud.databricks.com \
    --query-history query_history.jsonl --reported dbt-ol-events.jsonl --out events.jsonl
12 runs written; 11 left out as already reported; 0 rows naming something other than a table or view left out
```

- **One run per run of an entity.** The rows of one job run, notebook run or SQL
  statement become one run, with every table it read as an input and every table it wrote
  as an output, and one `COMPLETE` event at the time of its last row.
- **Tables are named as `dbt-ol` names them on Databricks:** `catalog.schema.table` in
  namespace `databricks://<workspace host>`. A converted run and a `dbt-ol` run that touch
  the same table therefore name the same dataset.
- **`--query-history` says what each statement was**, from an export of
  `system.query.history`. A `SELECT` writes nothing, although the lineage table records a
  read through a view as a row from the view's table to the view. Each run's job carries
  the statement's type (`DELETE`, `MERGE` …) in the standard `jobType` facet, and is named
  from dbt's tags (`dbt.seed.customers`) or from a comment the statement starts with
  (`-- nightly revenue refresh`).
- **`--reported` leaves out what another producer already sent**, by the statement id in
  `externalQuery.externalQueryId` and, with the query history, by dbt invocation: `dbt-ol`
  reports every model and test of an invocation it ran, and no seed, so a seed's load stays
  in. The invocation matters because `dbt-ol` does not always give the right statement id:
  for a model that sets Unity Catalog tags it gives the `ALTER … SET TAGS` that ran last.
- **Every table and view says which it is**, in the standard `datasetType` facet, from
  the lineage row's own `source_type` or `target_type`. A view stores no rows of its own,
  which matters to a reader working out where erased data can still be read.
- **A row whose source or target is not a table or a view**, such as a path or a volume,
  adds no dataset. The count of those rows is printed, so the output says how much of the
  history it left out.
- **Every event names this tool as its `producer`,** so a reader can tell lineage rebuilt
  from the history afterwards from lineage emitted while the job ran.
- **Converting the same rows twice writes the same events.** Run ids are derived from
  the workspace and the run, so a reader that removes duplicate events sees one run.

## Snowflake

The input is an export of `SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY` joined to
`QUERY_HISTORY` for `QUERY_TYPE`, `QUERY_TEXT`, `QUERY_TAG` and `EXECUTION_STATUS` (and
`END_TIME`, where it is there), as a JSON array or one row per line. Reading it needs a
role granted `IMPORTED PRIVILEGES` on the `SNOWFLAKE` database; the tool itself writes
nothing to the account. `ACCESS_HISTORY` is an Enterprise edition feature and fills in up
to three hours late.

On the run captured for qedro#78, with the events `dbt-ol` wrote for it, in
`tests/fixtures/snowflake-dbt-1.12`:

```console
$ warehouse-lineage snowflake access_history.json --account ACMEORG-AC00000 \
    --reported dbt-ol-events.jsonl --out events.jsonl
3 runs written; 11 left out as already reported; 0 objects other than a table or view left out
```

- **One run per statement.** `ACCESS_HISTORY` has one row per statement. Its inputs are
  the tables and views it read, the view a query named as well as the tables beneath it,
  and its outputs the ones it wrote, including a table or view it created or replaced.
  An `ALTER` or a `DROP` writes no rows and adds no output. `ACCESS_HISTORY` lists the
  table a `DELETE` or `MERGE` writes among what it read, too; that read is left out, as
  the table is not derived from itself.
- **Tables are named as Snowflake names them:** `DATABASE.SCHEMA.TABLE`, an unquoted
  identifier upper-cased, in namespace `snowflake://<ORG-ACCOUNT>` as `dbt-ol` gives it.
  `dbt-ol` spells the name as the dbt project does (`ACME_PROBE.acme.crm_customers`), so
  a reader joining the two has to resolve names as Snowflake does; qedro does.
- **Each run's job carries the statement's type** (`INSERT`, `MERGE`, `DELETE` …) in the
  standard `jobType` facet, and is named from the dbt node in the comment dbt ends every
  statement with (`dbt.seed.customers`), else from the session's `QUERY_TAG`, else from
  a comment the statement starts with. In the capture in
  `tests/fixtures/snowflake-sql-warehouse`, sent through the Python connector, Snowflake
  recorded the statements without their leading comments, so set `QUERY_TAG` to name
  the work.
- **`--reported` leaves out what `dbt-ol` already sent:** by the query id in
  `externalQuery.externalQueryId`, which it gives every model on Snowflake, and for a dbt
  test, which has none, by its starting inside a `dbt-ol` invocation of the same project.
  `dbt-ol` reports no seed, so a seed's load stays in.
- **Every table and view says which it is**, in the standard `datasetType` facet, from
  the object's `objectDomain`: a materialised view as `VIEW` with `subType`
  `MATERIALIZED`, an external, dynamic or Iceberg table as `TABLE` with that `subType`.
- **An object that is not a table or a view**, such as a stage, adds no dataset, and the
  count is printed.
- Who ran a statement stays out of the events, and converting the same rows twice
  writes the same events, as for Databricks.

## BigQuery

The input is an export of `INFORMATION_SCHEMA.JOBS_BY_PROJECT` (the same view as `JOBS`)
for the region the work ran in, as a JSON array or one row per line, with at least these
columns:

```sql
SELECT job_id, creation_time, end_time, job_type, statement_type, state, query,
       referenced_tables, referenced_logical_views, destination_table, labels, error_result
FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP '2026-12-14'
```

Reading other users' jobs needs `bigquery.jobs.listAll`, in the BigQuery Resource Viewer
role; the tool itself writes nothing to the project. The view keeps 180 days and is
current within seconds. Listing the same jobs through the API (`jobs.list`) is no
substitute: in the capture below it returned them without the tables they referenced.

On the work captured for qedro#76, in `tests/fixtures/bigquery-jobs`, with the events
`dbt-ol` wrote for its part:

```console
$ warehouse-lineage bigquery jobs.json --reported dbt-ol-events.jsonl --out events.jsonl
11 runs written; 11 left out as already reported; 2 query results kept in an anonymous table left out; 0 unfinished jobs left out
```

- **One run per finished job.** Its inputs are the tables in `referenced_tables` and the
  views in `referenced_logical_views`, so a read through a view names the view and the
  table beneath it, and its output is the `destination_table` of a statement that writes
  one: a `CREATE TABLE … AS SELECT`, a DML statement, a `CREATE VIEW`, a load or copy, and
  a `SELECT` whose destination a scheduled query names. An `ALTER`, a `DROP` or a
  `CREATE SCHEMA` adds no output. A `DELETE` or `MERGE` lists the table it writes among
  the tables it referenced; that read is left out, as for Snowflake.
- **Tables are named as `dbt-ol` names them on BigQuery:** `project.dataset.table` in
  namespace `bigquery`, so a converted run and a `dbt-ol` run name the same dataset.
- **A plain `SELECT` writes nothing.** BigQuery keeps its result in an anonymous table in
  a hidden dataset, whose name begins with `_`; that destination adds no dataset, and the
  count is printed.
- **Each run's job carries the statement's type** (`MERGE`, `DELETE`, `LOAD` …) in the
  standard `jobType` facet, and is named from the dbt node in the comment dbt starts every
  statement with, else from a comment the query starts with, which BigQuery keeps, else,
  for a scheduled query, from its configuration (`bigquery.scheduled_query.<config id>`,
  from the `dts_config_id` label), else from the job id.
- **`--reported` leaves out what `dbt-ol` already sent:** by the job id in
  `externalQuery.externalQueryId`, which it gives every model on BigQuery as
  `project:LOCATION.<job id>`, and for a dbt test by its invocation: dbt labels every job
  `dbt_invocation_id`, and `dbt-ol` puts the same id in each test's `dbt_run` facet.
  `dbt-ol` reports no seed, so a seed's load job stays in.
- **A view says it is one**, in the standard `datasetType` facet: a view read through,
  from `referenced_logical_views`, and one created, from its statement.
- A job still running when the view was read is left out and counted, so a later export
  converts it. Who ran a job stays out of the events, and converting the same rows twice
  writes the same events.

The history says what ran, and not why: a purpose or a legal basis still comes from
whoever declares it.

## Existing tools

None of these warehouses sends its own work out as OpenLineage events; each takes
OpenLineage in, into its own catalog, and where one records lineage of its own, it keeps
it there. Checked against each vendor's documentation on 2026-12-12, in
[qedro#76](https://github.com/cordata-tech/qedro/issues/76#issuecomment-7654979953):

- **Snowflake** takes OpenLineage events in through
  [external lineage](https://docs.snowflake.com/en/user-guide/external-lineage) and shows
  them in Snowsight. Snowflake Labs'
  [OpenLineage-AccessHistory-Setup](https://github.com/Snowflake-Labs/OpenLineage-AccessHistory-Setup),
  last changed in 2022, is a view over `ACCESS_HISTORY` that an Airflow DAG emits from.
  It keeps only statements that carry a `QUERY_TAG` and puts the object's domain in the
  namespace (`snowflake://ORG-ACCOUNT/Table`), so its events and `dbt-ol`'s name the same
  table differently, and it does not leave out what `dbt-ol` reported.
- **Databricks**: an
  [AWS Glue crawler](https://docs.aws.amazon.com/glue/latest/dg/catalog-lineage-databricks.html)
  converts `system.access.table_lineage`, `column_lineage` and `system.query.history` to
  OpenLineage and posts the events to the AWS Glue Data Catalog, which is where they stay.
- **BigQuery** records its own lineage in Knowledge Catalog (formerly Dataplex) and
  takes OpenLineage in; its API returns lineage in its own resources, not as OpenLineage.
- **Redshift** lineage is derived by Amazon SageMaker Catalog from Redshift's system
  tables and stored in DataZone.

warehouse-lineage writes the events to a file, for whatever reads OpenLineage, names
tables as `dbt-ol` does so the two producers' events join, and leaves out the work
`dbt-ol` already reported. It does not read BigQuery or Redshift yet.

## Licence

Apache-2.0.
