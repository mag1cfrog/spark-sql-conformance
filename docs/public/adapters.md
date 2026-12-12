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

The `documented` suite uses [`result.types`](protocol.md#documented-results).
The `registered` and `apache` suites use
[`result.schema`](protocol.md#registered-and-apache-results), which also
records column names.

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
