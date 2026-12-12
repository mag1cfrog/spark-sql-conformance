# Run your first Rust test

This test runs `SELECT hex(17)` in SQLite and passes the result to the
checker as an Arrow batch. It checks that the library catches the
[difference between Spark and SQLite](index.md). If you already have
a SQL session, [connect your engine directly](sessions.md).

## Create a test crate

You need Cargo and a C compiler for the bundled copy of SQLite. Your
own engine only needs the `arrow` feature if it returns Arrow batches.

```sh
cargo new --lib check-hex
cd check-hex
cargo add --dev spark-sql-conformance --features arrow
cargo add --dev arrow-array@58.4
cargo add --dev rusqlite@0.43 --features bundled
mkdir -p tests
```

Save this as `tests/hex.rs`.

```rust
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use spark_sql_conformance::{FailureKind, Outcome, documented_examples};
use std::error::Error;
use std::sync::Arc;

#[test]
fn detects_hex_difference() -> Result<(), Box<dyn Error>> {
    let mut suite = documented_examples()?;
    suite.cases.retain(|c| c.id == "scalar.math.hex/01" && c.ansi);
    assert_eq!(suite.cases.len(), 1);

    let db = rusqlite::Connection::open_in_memory()?;
    let report = suite.run(|query| -> Result<_, Box<dyn Error>> {
        let value: String = db.query_row(query.sql, [], |row| row.get(0))?;
        let column: ArrayRef = Arc::new(StringArray::from(vec![value]));
        let batch = RecordBatch::try_from_iter([("hex", column)])?;
        Ok(Outcome::from_batch(&batch)?)
    })?;

    assert_eq!(report.failures().len(), 1);
    assert_eq!(report.failures()[0].kind, FailureKind::ValueMismatch);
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
assert!(report.is_success(), "{:?}", report.failures());
```

That assertion fails for SQLite. For your own engine, [register the test
tables and run the suite](sessions.md) or [check only queries that
return rows](profiles.md).
