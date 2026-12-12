# Snowflake: `dbt-ol`'s events beside `ACCESS_HISTORY` for the same run

qedro-lab's three seeds and four models, built by `dbt-ol` 1.55.0 with dbt-core 1.12.7
and dbt-snowflake 1.12.5 on a Snowflake trial account (Enterprise, AWS EU Zurich) on
2026-12-05, for [qedro#78](https://github.com/cordata-tech/qedro/issues/78): `dbt-ol
seed`, `run`, `test` and `run` again. Real exports, not hand-written, copied unchanged
from qedro at commit `ffbb3166`, where they were scrubbed.

- `dbt-ol-events.jsonl`: the 26 events `dbt-ol` wrote, from qedro's
  `tests/fixtures/dbt-snowflake-1.12/events.jsonl`.
- `access_history.json`: `SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY` joined to
  `QUERY_HISTORY` for `QUERY_TYPE`, `QUERY_TEXT`, `QUERY_TAG` and `EXECUTION_STATUS`, the
  14 statements that read or wrote an object in the probe's database, from qedro's
  `tests/fixtures/dbt-snowflake-1.12-account/access_history.json`. Written by
  `export.py account-usage` in the probe with the Snowflake Python connector, a JSON
  array, VARIANT columns parsed from their JSON text, the session in UTC.

**What was replaced:** the account identifier, by `ACMEORG-AC00000` in both files. The
user is the probe's service user, `PROBE_USER`. The seed loads' query text holds
qedro-lab's fictitious customers.

**What it holds:** the three seed loads (`INSERT`), which `dbt-ol` does not report; four
`CREATE_TABLE_AS_SELECT` per `run`, each with the query id `dbt-ol` gave the model in
`externalQuery`; and one `SELECT` per dbt test, which `dbt-ol` reports as one test job
with no query id. dbt ends each statement with a comment naming its node, without the
invocation. Objects are named upper-case, `ACME_PROBE.ACME.CRM_CUSTOMERS`, where
`dbt-ol` sends `ACME_PROBE.acme.crm_customers`.
