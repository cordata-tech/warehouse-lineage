# warehouse-lineage

Writes OpenLineage events from the history a warehouse keeps about its own queries, for
the work that runs inside the warehouse and so emits no OpenLineage: statements from a
SQL editor or a BI tool, scheduled queries, and jobs on compute where no listener can be
installed. The events go to a file, from which anything that reads OpenLineage can take
them: Marquez, or [qedro](https://github.com/cordata-tech/qedro), which builds a GDPR
Art. 30 record from lineage and is why this tool exists
([qedro#76](https://github.com/cordata-tech/qedro/issues/76)).

It is pre-alpha and unreleased. Databricks is the first warehouse; Snowflake is next.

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

`--reported dbt-events/*.json` adds the events `dbt-ol` wrote for the same workspace.

- **One run per run of an entity.** The rows of one job run, notebook run or SQL
  statement become one run, with every table it read as an input and every table it wrote
  as an output, and one `COMPLETE` event at the time of its last row.
- **Tables are named as `dbt-ol` names them on Databricks:** `catalog.schema.table` in
  namespace `databricks://<workspace host>`. A converted run and a `dbt-ol` run that touch
  the same table therefore name the same dataset.
- **`--reported` leaves out what another producer already sent.** `dbt-ol` gives each
  model's run the statement id it ran as `externalQuery.externalQueryId`, and a statement
  whose id one of those events carries is not converted again.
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
