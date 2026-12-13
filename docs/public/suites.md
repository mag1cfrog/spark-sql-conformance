# Test suite coverage

The four suites check **9,757 executions** of **7,812 distinct SQL
statements** against Apache Spark 4.2.0. Some examples share the same
SQL. Each ANSI setting is a separate execution.

| Suite | Expected results | Expected errors | Total |
| --- | ---: | ---: | ---: |
| `registered` | 24 | 0 | 24 |
| `documented` | 2,680 | 184 | 2,864 |
| `apache` | 4,264 | 1,821 | 6,085 |
| `regressions` | 625 | 159 | 784 |
| **All suites** | **7,593** | **2,164** | **9,757** |

For [Spark 4.3.0](cli.md#choose-a-spark-release), the Apache suite has
5,833 cases. The other suites use the same SQL with answers recorded on
4.3.0. In total, Spark returns rows for 7,405 cases and errors for 2,100.
Different releases can include different queries, so compare engine
scores within one release.

Run `spark-sql-conformance reference --format json > reference.json` with
Java 21 and `uv` to verify the full selection against PySpark. Run
[one suite or case](cli.md) to investigate a difference.

## Registered tables

Twelve queries run with ANSI mode off and on over two input views,
`customers` and `active`. Use this suite to check how an engine handles
table registration, joins, aggregates and windows. View definitions travel
with the [request](protocol.md#request-fields).

## Documented functions

The suite runs 1,432 examples in both ANSI modes. It includes Spark's
built-in function examples and extra calls for aliases, operators and
optional arguments. The checker compares types and rows without requiring
top-level names. See [how to rebuild the answers](capture.md).

## Apache golden files

The [Apache suite](apache.md) covers 107 of 349 default golden files
in Spark 4.2.0 and 105 of 367 in Spark 4.3.0. Each query runs with
ANSI on in UTC, either on its own or with local temporary views.
Each ID keeps the original file path and statement number. Gaps in
numbering account for view setup and cleanup.

For Spark 4.3.0, the PySpark and Java checks enable
`spark.sql.planChangeValidation` to match Spark's own tests. With that
setting off, `group-analytics.sql#105` returns a different error code.

## SQL regressions

Run `spark-sql-conformance run --suite regressions -- ./my-engine`
to check 392 standalone queries with ANSI off and on. These cases cover
decimal rounding, map lookups, window frames, aggregates, nested intervals
and other SQL behavior. The checker compares recorded column names,
types and rows or the SQL error condition.

The [source cases](https://github.com/mag1cfrog/delta-arrow-reader/tree/b6a240d847c30a5597c9660ad73c3fb35a4242fc/crates/delta-arrow-reader-spark-sql/tests/fixtures)
come from work on Sail compatibility. Eight queries already run in both
ANSI modes in the documented suite. The importer skips those queries
and records fresh answers with PySpark. To refresh the snapshot, point
`FIXTURES` at the linked directory in a trusted checkout. Review the SQL
in `sail-regressions` and `function-resolution` first.

```sh
mkdir -p target
python3 -B fixtures/import_regressions.py "$FIXTURES" target/regressions.json
diff -u fixtures/references/4.2.0/regressions.json target/regressions.json
cargo run --locked -- reference --suite regressions
```

## Export the registered suite to SQLLogicTest

From the repository root, export the queries for the
[Apache DataFusion Spark runner](https://github.com/apache/datafusion-spark/tree/main/crates/sqllogictest/scripts).

```sh
cargo run --locked --example export_slt > analytics.slt
```

SQLLogicTest type letters group integer widths and decimal precisions.
Use the [Rust checker](sessions.md) when you need exact types and column names.
