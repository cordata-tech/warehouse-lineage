# warehouse-lineage

Writes OpenLineage events from the history a warehouse keeps about its own queries, for
the work that runs inside the warehouse and so emits no OpenLineage: statements from a
SQL editor or a BI tool, scheduled queries, and jobs on compute where no listener can be
installed. The events go to a file, from which anything that reads OpenLineage can take
them: Marquez, or [qedro](https://github.com/cordata-tech/qedro), which builds a GDPR
Art. 30 record from lineage and is why this tool exists
([qedro#76](https://github.com/cordata-tech/qedro/issues/76)).

It is pre-alpha, at its first release. Databricks is the first warehouse; Snowflake is
next.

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

The history says what ran, and not why: a purpose or a legal basis still comes from
whoever declares it.

## Licence

Apache-2.0.
