# Test suite coverage

Choose a [Spark release](cli.md#choose-a-spark-release) before comparing
engines. The Apache tests change between releases, and the same SQL can
produce different answers. Some examples share the same SQL. Each ANSI
setting counts as a separate execution.

| Spark release | Distinct SQL statements | Expected results | Expected errors | Executions |
| --- | ---: | ---: | ---: | ---: |
| 4.2.0 (default) | 7,812 | 7,593 | 2,164 | **9,757** |
| 4.3.0 | 7,865 | 7,652 | 2,150 | **9,802** |

Open the leaderboard for [Spark 4.2.0](leaderboard.html?spark=4.2.0)
or [Spark 4.3.0](leaderboard.html?spark=4.3.0). Switching releases keeps
the same engines, input mode and comparison profile. The scores use
exact comparisons, including for floating-point values.

The registered, documented and regression suites use the same queries
on both releases. Each release has its own recorded answers.

| Suite | Expected results | Expected errors | Total |
| --- | ---: | ---: | ---: |
| `registered` | 24 | 0 | 24 |
| `documented` | 2,680 | 184 | 2,864 |
| `apache` on 4.2.0 | 4,264 | 1,821 | 6,085 |
| `apache` on 4.3.0 | 4,323 | 1,807 | 6,130 |
| `regressions` | 625 | 159 | 784 |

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
in Spark 4.2.0 and 106 of 367 in Spark 4.3.0. Each query runs with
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
come from work on Sail compatibility. The import skipped eight queries
already covered in both ANSI modes by the documented suite. The
[reference tool](capture.md) reads the remaining queries from
`fixtures/regression-queries.json` and records fresh answers with PySpark.

## Export the registered suite to SQLLogicTest

From the repository root, export the queries for the
[Apache DataFusion Spark runner](https://github.com/apache/datafusion-spark/tree/main/crates/sqllogictest/scripts).

```sh
cargo run --locked --example export_slt > analytics.slt
```

SQLLogicTest type letters group integer widths and decimal precisions.
Use the [Rust checker](sessions.md) when you need exact types and column names.
