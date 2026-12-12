# Test a SQL engine from Rust

Compare your engine's results with Apache Spark 4.2.0 in a Rust test.
The crate includes the SQL, input tables and answers. Your engine runs
the queries. To try a complete test first, [run one query with SQLite
and Arrow](https://mag1cfrog.github.io/spark-sql-conformance/rust/).
The [user guide](https://mag1cfrog.github.io/spark-sql-conformance/)
covers the CLI and [test suites](https://mag1cfrog.github.io/spark-sql-conformance/suites/).

```sh
cargo add --dev spark-sql-conformance serde_json
```

## Run the registered queries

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

`registered_queries()` supplies two input views. Both this suite and
`apache_queries()` expect `Outcome<QueryResult>`. For `documented_examples()`,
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

Enable the optional `arrow` feature.

```sh
cargo add --dev spark-sql-conformance --features arrow
```

Use `arrow_result!(arrow_ipc, schema, &batches)?.into_outcome()` inside
a single-suite callback. Pass the IPC module from your engine's Arrow
version. The macro writes an uncompressed stream in memory and the
checker decodes it. Keep the executed schema even for zero batches.
If you have the stream already, use `ArrowResult::from_ipc(bytes)?`.
The IPC path preserves unsigned integers. An engine returning `UInt64`
where Spark expects `long` gets a type mismatch. Use `with_types` on
the Arrow result to supply TIME precision or interval qualifiers from
the engine. Put `serde_json::Value::Null` in positions to infer.

For Arrow 58 you can skip serialization. Use `Outcome::from_batch`
for one batch or `Outcome::from_arrow` with a schema and zero or more
batches. These direct conversions reject unsigned integers when the
suite expects a Spark type. For documented examples,
`Outcome::from_arrow_with_types` accepts the engine's Spark JSON types
when the Arrow schema cannot express them. Get the types from the
executed plan. Copying reference types would hide type mismatches.

For Spark VARIANT, enable `arrow-variant`. It includes `arrow` and decodes
Spark's `value` and `metadata` buffers with the Apache Parquet Variant
decoder. For Apache types the Arrow helper does not support, return
a `QueryResult` directly.
