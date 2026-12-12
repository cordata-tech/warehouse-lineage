# AGENTS.md

Instructions for a coding agent, or a person, changing this repository. They are the
short form of [CONTRIBUTING.md](CONTRIBUTING.md), which gives the reasons; where the two
ever disagree, CONTRIBUTING.md is right and this file is the bug.

warehouse-lineage writes OpenLineage events from the history a warehouse keeps about its
own queries (Databricks' `system.access.table_lineage` and Snowflake's
`ACCOUNT_USAGE.ACCESS_HISTORY`), for work that emits no
OpenLineage itself. It reads an export of that history and writes events; it is the
converter decided on in [qedro#76](https://github.com/cordata-tech/qedro/issues/76).

## How a change gets in

- **Fork, branch, open a pull request against `main`.** Do not push to `main`, and do
  not create, move or delete a `v*` tag: once releases exist, pushing one publishes to
  PyPI, where a version can never be reused. Releases are the maintainer's.
- **The checks have to pass**, the same ones CI runs on Python 3.12, 3.13 and 3.14:

  ```bash
  pip install -e ".[dev]"
  pytest -q
  ruff check . && ruff format --check . && codespell
  # or once: pre-commit install, to run ruff and codespell before each commit
  ```

- **Add a test for the behaviour you change**, named for what it protects ("a statement
  another producer reported is left out"), not for the function it calls.
- **Add a line under `## Unreleased` in `CHANGELOG.md`**, saying what a user would notice.
- **Sign off every commit** with `git commit -s`. The `Signed-off-by:` line is your
  statement under the [Developer Certificate of Origin](https://developercertificate.org)
  that you may contribute the change under the Apache-2.0 licence; the DCO check fails a
  pull request where a commit lacks one matching its author. **Sign the commit** too, with
  an SSH or GPG key, and explain the reasoning in the message rather than the diff.
- **Agents are welcome, and saying so is welcome too, not required.** The person opening
  the pull request is responsible for every line, has read every line, and answers
  review on it.
- **A pull request that touches a path listed separately in `.github/CODEOWNERS`** says in
  its description which rule below it keeps.

## Ask before changing these

An agent asks the person it works for before modifying any of these, naming the path and
what the change would do to the events — for example: *"This changes how a run's id is
derived, so a reader that already holds yesterday's events would count every run twice.
Do you want that?"*

- How a dataset is named (`namespace`, `name`) in `src/warehouse_lineage/databricks.py`
  and `snowflake.py`: the names have to match what `dbt-ol` and openlineage-spark write
  for the same table, or a reader sees two datasets.
- How rows are grouped into runs and how a run id is derived: both decide whether the
  same work is counted once.
- `PRODUCER` in `src/warehouse_lineage/__init__.py`: how a reader tells these events from
  ones emitted while the job ran.
- `dependencies` in `pyproject.toml`: the base install is one package.
- `.github/workflows/`.

## Never

- **Never write to the warehouse, or open a connection of its own.** The tool reads an
  export and writes events; no module imports a network or database client
  (`test_the_package_opens_no_connection`). Reading the history views directly, if it
  comes, needs an issue first and read access alone.
- **Never copy who ran a statement into an event.** A history row names its user; the
  events do not (`test_who_ran_a_statement_stays_out_of_the_events`).
- **Never infer a purpose, a legal basis or a classification.** The history says what
  ran, not why; a field the history does not hold is absent from the event.
- **Never drop a row silently.** A row the tool cannot turn into a dataset is counted and
  the count is printed (`test_a_row_writing_a_path_adds_no_dataset_and_is_counted`).
- **Never let the output depend on when it ran.** The same rows give the same events
  (`test_converting_twice_gives_the_same_events`), so a reader can tell a repeated run
  from a new one.
- **Never edit a captured fixture by hand.** `tests/fixtures/` holds real exports, each
  with a README naming where and how it was captured and what was replaced.

## How to work here

- **Check a column or field name against the source**: Databricks' documentation of the
  system table and a real export, and the OpenLineage spec for an event or facet. A
  plausible name that does not exist is the error that looks most like work.
- **Test against real captures**, not only synthetic rows.
- **One concern per pull request.**
- **No new runtime dependency without an issue first.**
- **Security problems go to [SECURITY.md](SECURITY.md)**, never a public issue.

## Where things are

- `src/warehouse_lineage/databricks.py` and `snowflake.py`: rows to runs, and what other
  events report.
- `src/warehouse_lineage/__main__.py`: the `warehouse-lineage` command.
- `tests/`: `test_databricks.py` for the conversion, `test_sql_warehouse.py` for a SQL
  warehouse's history beside `dbt-ol`'s events, `test_snowflake.py` for Snowflake's,
  `test_reach.py` for what SECURITY.md says the package can reach.
- `tests/fixtures/`: real exports, each with a README.

Python 3.12 is the floor; do not add workarounds for older versions.
