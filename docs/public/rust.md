# Run your first Rust test

This test runs `SELECT hex(17)` in SQLite and passes the result to the
checker as an Arrow batch. It checks that the library catches the
[difference between Spark and SQLite](index.md). If you already have
a SQL session, [connect your engine directly](sessions.md).

## Create a test crate

You need Cargo and a C compiler for the bundled copy of SQLite.
The `arrow` feature lets the checker read batches from your engine's
Arrow IPC writer.

```sh
cargo new --lib check-hex
cd check-hex
cargo add --dev spark-sql-conformance --features arrow
cargo add --dev arrow-array arrow-ipc
cargo add --dev rusqlite --features bundled
mkdir -p tests
```

Save this as `tests/hex.rs`.

```rust
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use spark_sql_conformance::{ExecutionError, SparkSuite, arrow_result};
use std::error::Error;
use std::sync::Arc;

#[test]
fn detects_hex_difference() -> Result<(), Box<dyn Error>> {
    let db = rusqlite::Connection::open_in_memory()?;
    let report = SparkSuite::documented()
        .with_case("scalar.math.hex/01")
        .with_ansi(true)
        .run(|case| {
            let value: String = db
                .query_row(case.sql(), [], |row| row.get(0))
                .map_err(ExecutionError::sql)?;
            let column: ArrayRef = Arc::new(StringArray::from(vec![value]));
            let batch =
                RecordBatch::try_from_iter([("hex", column)]).map_err(ExecutionError::runner)?;
            Ok(arrow_result!(arrow_ipc, batch.schema(), [&batch])?)
        })?;

    assert_eq!(report.summary().total, 1);
    assert_eq!(report.summary().value_mismatch, 1);
    Ok(())
}
```

## Run the test

```sh
cargo test --test hex
```

Expect **1 passed**. The test passes because the checker caught SQLite
returning `3137` where Spark returned `11`. To require a match with Spark,
replace the last two assertions with this one.

```rust
assert!(report.is_success(), "{:?}", report.summary());
```

That assertion fails for SQLite. For your own engine, [register the test
tables and run the suite](sessions.md) or [check only queries that
return rows](profiles.md).
