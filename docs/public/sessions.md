# Test a SQL engine from Rust

Compare your engine's results with Apache Spark in a Rust test.
The crate includes the SQL, input tables and answers. Your engine runs
the queries. To try a complete test first, [run one query with SQLite
and Arrow](https://mag1cfrog.github.io/spark-sql-conformance/rust/).
The [user guide](https://mag1cfrog.github.io/spark-sql-conformance/)
covers the CLI and [test suites](https://mag1cfrog.github.io/spark-sql-conformance/suites/).

## Run all suites

Add the checker to your engine's test dependencies.

```sh
cargo add --dev spark-sql-conformance
```

`SparkSuite::all()` sends each query to the same callback. To run one
suite, use `SparkSuite::registered()`, `SparkSuite::documented()`,
`SparkSuite::apache()` or `SparkSuite::regressions()`. This example checks rows and types for
queries where Spark returned data. Use `Profile::Full` to include
column names and expected SQL errors.

```rust
use spark_sql_conformance::{ExecutionError, Profile, SparkSuite, SqlResult, View};
use std::io;

trait Session {
    async fn reset(&mut self, ansi: bool, timezone: &str, tables: &[View]) -> Result<(), ExecutionError>;
    async fn query(&mut self, sql: &str) -> Result<SqlResult, String>;
}

async fn check(session: &mut impl Session) -> io::Result<()> {
    let report = SparkSuite::all()
        .with_profile(Profile::Data)
        .run_async(async |case| {
            if case.reset_session() {
                session.reset(case.ansi(), case.timezone(), case.tables()).await?;
            }
            session.query(case.sql()).await.map_err(ExecutionError::sql)
        }).await?;
    report.print_summary();
    report.write_json("results.json")?;
    report.write_html("report.html")?;
    if !report.is_success() {
        return Err(io::Error::other("Spark SQL checks failed. See report.html"));
    }
    Ok(())
}
```

The default reference is Spark 4.2.0. For Spark 4.3.0, import
`SparkVersion` and call `.with_spark_version(SparkVersion::V4_3)` on
the suite. Use `SparkVersion::ALL` to run a separate check for each
bundled release.

Call `check(&mut session).await?` from your test. The runner returns a
report even when every query fails. The helper saves both files before
checking the score, so you can inspect failures in `report.html`.

The trait describes the session in this example. You can call your
engine directly inside the closure. For a synchronous engine use `run`.
For Arrow batches, return `Ok(arrow_result!(arrow_ipc, schema, batches)?)`.
For other engines, return `SqlResult` with the
[same names, types and rows as the CLI](https://mag1cfrog.github.io/spark-sql-conformance/protocol/).

On reset, clear the old views, apply ANSI mode and the time zone, then
register each view in order. A setup failure blocks the remaining cases
that share those inputs. All blocked cases count as failures. Read
`case.sql()` just before execution. That starts the clock check. Call
`case.finish_query()` after collecting rows to exclude conversion time.

Only `ExecutionError::sql` and `ExecutionError::condition` can match a
Spark error. If the engine provides a code, use
`ExecutionError::condition("DIVIDE_BY_ZERO", error)`. Otherwise,
`ExecutionError::sql(error)` recognizes a leading code such as
`[DIVIDE_BY_ZERO]`. The report keeps the original message.
Pass the code without brackets. An empty or bracketed condition counts
as a runner error. Low-level Rust callers constructing `Outcome::Failure`
directly should put the code in `error`. The separate `condition` field
belongs to the CLI protocol.

Pass planned Spark types with `with_types` for documented queries that
failed after planning.

Use `ExecutionError::input` when the engine rejects a view or a table.
Use `ExecutionError::setup` if the harness cannot prepare the session.
Both block the remaining queries that share the setup. The report counts
the former as input errors and the latter as runner errors.

## Recover after a failed query

Add `.with_panic_isolation()` to `SparkSuite` to catch unwinding panics.
Add `.with_timeout(std::time::Duration::from_secs(30))` to bound each
callback, including setup. A pending future is dropped on timeout.
After an engine error or timeout, `case.reset_session()` is true on the
next call. Discard the old session before continuing.

Blocking code can only be marked late when it returns. To interrupt a
blocked process or recover from a native abort, use the
[streaming CLI](https://mag1cfrog.github.io/spark-sql-conformance/protocol/#stream-results).

To reproduce one failure, add `.with_case("empty_rollup").with_ansi(true)`
before `run_async`. An empty selection returns an error.

## Allow floating-point rounding

The default comparison is exact. To allow small differences in finite
`FLOAT` and `DOUBLE` columns, set an absolute and a relative bound. This
example uses only the relative bound.

```rust
use spark_sql_conformance::{FloatTolerance, Profile, SparkSuite};

let bounds = FloatTolerance::new(0.0, 1e-12)?;
let suite = SparkSuite::all()
    .with_profile(Profile::Data)
    .with_float_tolerance(bounds);
# Ok::<(), std::io::Error>(())
```

For a low-level `Suite` or `SuiteReport::check`, pass
`Profile::Data.with_float_tolerance(bounds)` in place of `Profile::Data`.
See [how the bounds work](https://mag1cfrog.github.io/spark-sql-conformance/profiles/#check-floating-point-differences).

## Load input tables from Arrow

By default your engine runs the SQL that defines each view. If that
step fails, enable the `arrow` feature and add `.with_arrow_inputs()`
before `run_async`. The crate bundles the rows Spark produced for each
view, so you can run the original query without starting Spark.

On reset, loop over `case.tables()`. For each `ArrowTable`, call
`let (schema, batches) = arrow_input!(arrow_ipc, table)?;` with your
engine's IPC module. If the engine reads IPC streams directly, pass it
`table.ipc()`. Keep the schema even for empty tables. Empty tables and
tables with TIME or year-month intervals carry the original Spark schema
in the Arrow schema metadata under `spark_schema`. For example, the
`time64[ns]` column in `trunc_time_view` holds Spark `time(6)` values.

Register `table.name` using the same case rules as your SQL parser.
For example, a query that reads `testData` might look up `testdata`.
Return query results as usual. The report marks this run as `arrow`.
Use the default `sql` mode to include view creation in the test.

## Run the registered queries

Use `registered_queries()` to register the two views yourself and return
an `Outcome` for each query. This example prints the report as JSON.

```sh
cargo add --dev spark-sql-conformance serde_json
```

This helper takes a mutable reference to your UTC session. Implement
`Engine` for your session type and call `check(&mut session)?` from a
test. In `execute`, apply `query.ansi` before running `query.sql`.

```rust
use spark_sql_conformance::{Outcome, Query, QueryResult, registered_queries};
use std::error::Error;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

trait Engine {
    fn register_view(&mut self, name: &str, sql: &str) -> Result<()>;
    fn execute(&mut self, query: Query<'_>) -> Result<Outcome<QueryResult>>;
}

fn check(session: &mut impl Engine) -> Result<()> {
    let suite = registered_queries()?;
    assert_eq!(suite.timezone, "UTC");
    for (name, sql) in &suite.tables {
        session.register_view(name, sql)?;
    }
    let report = suite.run(|query| session.execute(query))?;
    println!("{}", serde_json::to_string(&report)?);
    assert!(report.is_success(), "{:?}", report.failures());
    Ok(())
}
```

The trait only groups the two operations for this example. For an async
callback, use `suite.run_async(execute).await`. Both methods
record execution times for queries that read the clock.

Return a SQL error as `Ok(Outcome::Failure { error, types })`. Use
`Outcome::Unsupported` for missing engine features and `Outcome::RunnerError`
when a particular query cannot run or its result cannot be converted.
Returning an outer `Err` stops the suite.

## Select a suite and profile

`registered_queries()` supplies two input views. This suite,
`apache_queries()` and `regression_queries()` expect `Outcome<QueryResult>`. For `documented_examples()`,
return `Outcome<TypedRows>` instead. For `apache_queries()`, register
`query.views` in order using each view's `name` and `sql`. Start a clean
session when the list changes, even if it becomes empty. Consecutive
queries with identical views can share a session.

```rust
use spark_sql_conformance::{Profile, apache_queries};

fn main() -> serde_json::Result<()> {
    let suite = apache_queries()?;
    let data = suite.with_profile(Profile::Data);
    let queries: Vec<_> = data.cases().map(|case| case.query()).collect();
    assert!(!queries.is_empty());
    assert!(queries.len() < suite.cases.len());
    Ok(())
}
```

The borrowed view supports `run`, `run_async` and `check_batch`. The original
suite keeps all cases and uses `Profile::Full`. For a batch, send only
the queries from the view and check replies against that same view.
Use `report.profile()` to see which [profile](https://mag1cfrog.github.io/spark-sql-conformance/profiles/)
produced a report.

## Compare Arrow batches

Enable the `arrow` feature and use your engine's Arrow IPC module, as in
the [single-query example](https://mag1cfrog.github.io/spark-sql-conformance/rust/).

```sh
cargo add --dev spark-sql-conformance --features arrow
```

Return `Ok(arrow_result!(arrow_ipc, schema, &batches)?)` from a
`SparkSuite` callback. If your callback returns an `Outcome`, call
`.into_outcome()` on the Arrow result. The macro writes an uncompressed
stream in memory and the checker decodes it. Keep the executed schema
even for zero batches.
If you have the stream already, use `ArrowResult::from_ipc(bytes)?`.
The IPC path preserves unsigned integers. An engine returning `UInt64`
where Spark expects `long` gets a type mismatch. Use `with_types` on
the Arrow result to supply TIME precision, interval qualifiers or string
collations from the engine. Put `serde_json::Value::Null` in positions to infer.

Durations keep their original units unless you supply a Spark interval
type. Conversion to microseconds must be exact. The IPC path preserves
`24:00:00` as distinct from midnight and keeps Arrow union tags and
values. A union has its own type and cannot pass as Spark VARIANT.

If your engine and the checker share the same `arrow-array` dependency,
you can skip serialization. Use `Outcome::from_batch` for one batch or
`Outcome::from_arrow` with a schema and zero or more batches.
These direct conversions reject unsigned integers when the
suite expects a Spark type. For documented examples,
`Outcome::from_arrow_with_types` accepts the engine's Spark JSON types
when the Arrow schema cannot express them. Get the types from the
executed plan. Copying reference types would hide type mismatches.

For Spark VARIANT, enable `arrow-variant`. It includes `arrow` and decodes
Spark's `value` and `metadata` buffers with the Apache Parquet Variant
decoder. For Apache types the Arrow helper does not support, return
a `QueryResult` directly.
