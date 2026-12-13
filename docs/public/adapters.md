# Connect an engine in any language

Write a program that can execute SQL and exchange JSON over standard
input and output. The CLI starts one process per suite. It keeps the
expected answers and sends the program just the SQL and session inputs.

Try it with the [SQLite example](index.md). Once you have the CLI and
Python 3, download the adapter and select the one query it handles.

```sh
curl -fsSLO https://mag1cfrog.github.io/spark-sql-conformance/sqlite_hex.py
spark-sql-conformance run --case scalar.math.hex/01 --ansi true \
  -- python3 sqlite_hex.py
```

The CLI exits with 1 because SQLite and Spark disagree on the value.

For Python, the [optional helper](#use-the-python-helper) handles the
protocol, session resets and Arrow tables.

## Follow one request

The CLI sends this request for the `documented` suite.

```json
{
  "suite": "documented",
  "spark_version": "4.2.0",
  "timezone": "UTC",
  "tables": {},
  "cases": [
    {
      "id": "scalar.math.hex/01",
      "ansi": true,
      "sql": "SELECT hex(17)"
    }
  ]
}
```

The CLI closes stdin after the request. Read it to the end, run the SQL
and return one JSON array on stdout. Write logs to stderr. The SQLite
process returns the string it got from the query.

```json
[
  {
    "id": "scalar.math.hex/01",
    "ansi": true,
    "result": {
      "types": ["string"],
      "rows": [["3137"]]
    }
  }
]
```

The [example program](sqlite_hex.py) handles only this one function
example. It reports other cases as unsupported. SQLite has no Spark
ANSI setting, so the example echoes the flag to identify the case.

## Connect your engine

For one adapter that handles all suites, return
[`names`, `types` and `rows`](protocol.md#one-result-format-for-all-suites)
in each result. You can also return [Arrow batches](protocol.md#arrow-results).

1. Set the session time zone from `timezone`. For each entry in
   `tables`, create a temporary view with that name using the supplied SQL.
   The registered suite provides two tables and omits the `suite` field.
   If your engine cannot parse Spark's `SELECT * FROM VALUES` syntax,
   load the same columns and rows with native code or equivalent SQL.
   SQLite accepts `CREATE TEMP VIEW name(columns) AS VALUES ...`.
2. Apply each query's `ansi` setting. For Apache cases,
   [register local views](protocol.md#apache-views). Run each test query
   unchanged.
3. Report the types and values from your engine. If a query fails, send
   a [SQL error or failure reason](protocol.md#errors-and-unsupported-queries)
   and continue with the next case.
4. Return exactly one observation per `(id, ansi)` pair, in any order.
   Use the same [result format](protocol.md) for all comparison profiles.

Start with the 24 registered cases to check table setup and ordering.
Use the command that matches how you start your adapter.

```sh
spark-sql-conformance run --suite registered -- ./my-engine
spark-sql-conformance run --suite registered --format json \
  -- python3 my_engine.py > report.json
```

[Read the report](reports.md), [track regressions in CI](baseline.md)
or [choose a larger suite](suites.md).

## Use the Python helper

Export the helper next to your adapter. It requires Python 3.10 or later.
This example uses only the standard library.

```sh
spark-sql-conformance --python-helper > spark_sql_conformance.py
```

Save the SQLite example below as `check_hex.py`. It handles
the single string column returned by `hex(17)`.

```python
import sqlite3
from spark_sql_conformance import run


def connect(ansi, timezone):
    return sqlite3.connect(":memory:")


def execute(db, sql):
    value, = db.execute(sql).fetchone()
    return {"types": ["string"], "rows": [[value]]}


run(connect, None, execute, sql_errors=sqlite3.Error)
```

```sh
spark-sql-conformance run --case scalar.math.hex/01 --ansi true \
  -- python3 check_hex.py
```

Expect the same mismatch as above. The CLI selects batch or streaming
output automatically. Add `--stream-timeout-ms 30000` before `--` for
a per-query deadline. Call `run` once per adapter process. It reserves
stdout for replies and redirects engine logs to stderr through shutdown.

For a full adapter, use `run(connect, register, execute, sql_errors=...)`.

- `connect(ansi, timezone)` opens a session with the requested settings.
  If your engine needs the Spark reference version, call
  `run(connect, register, execute, pass_spark_version=True)` and define
  `connect(ansi, timezone, *, spark_version)`. The helper passes the
  selected version as a string in both batch and streaming runs.
  The helper opens a fresh session when ANSI mode or the input views
  change. It calls `session.close()` if available. For other cleanup,
  pass a callback such as `close=lambda session: session.stop()`.
- `register(session, name, source)` installs each view in order. The
  source is a SQL string or, with `--inputs arrow`, a PyArrow table.
  Pass `None` only for queries without inputs.
- `execute(session, sql)` returns a [result dictionary](protocol.md#one-result-format-for-all-suites),
  a PyArrow table or a record batch. For Arrow inputs or results,
  install `pyarrow` in the adapter environment and
  [enable Arrow in the CLI](cli.md#use-arrow-inputs-or-results).

Pass an engine SQL exception class or a tuple of classes in `sql_errors`.
During registration, these exceptions block queries sharing the input.
During execution, the helper sends the original message and any code
returned by `getCondition()`. You can also raise
`SqlError(message, condition=code, types=types)` from the helper module
to supply the planned types. Raise `InputError` for a rejected input.
During execution, this marks only the current query as blocked, so a
lazy engine can still read other tables. Raise `EngineError` for an
engine fault. Unexpected callback errors during
registration or execution count as runner errors. Connection failures
stop the run.
