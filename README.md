# Spark SQL Conformance

[![User guide](https://img.shields.io/badge/User_guide-08685b?style=flat-square)](https://mag1cfrog.github.io/spark-sql-conformance/)
[![Rust API](https://img.shields.io/badge/Rust_API-345068?style=flat-square)](https://docs.rs/spark-sql-conformance/)
[![crates.io](https://img.shields.io/badge/crates.io-ea7233?style=flat-square)](https://crates.io/crates/spark-sql-conformance)
[![CI](https://img.shields.io/github/actions/workflow/status/mag1cfrog/spark-sql-conformance/ci.yml?style=flat-square&label=CI)](https://github.com/mag1cfrog/spark-sql-conformance/actions/workflows/ci.yml)

Test your engine against **Apache Spark** using the Rust library or CLI.
The suite includes the SQL, sample data and expected results, so you can
run it without installing Spark.

## [Spark SQL compatibility leaderboard](https://mag1cfrog.github.io/spark-sql-conformance/leaderboard.html?utm_source=readme&utm_medium=referral&utm_content=leaderboard)

Choose a [Spark release](https://mag1cfrog.github.io/spark-sql-conformance/suites/) to see how often each engine matches its results.
[Compare two engines](https://mag1cfrog.github.io/spark-sql-conformance/leaderboard.html?utm_source=readme&utm_medium=referral&utm_content=compare#compare)
to find queries that pass on one and fail on the other.

## Try one query

```sql
SELECT hex(17)
```

**Spark returns `11`. SQLite returns `3137`.** Spark converts the number
to hexadecimal. SQLite encodes the characters `1` and `7` as `31` and `37`.

[Open the report](https://mag1cfrog.github.io/spark-sql-conformance/sample-report.html)
and expand `scalar.math.hex/01` to see both answers.

This Python 3 example handles only `hex(17)`. Keep `--case` in the command.

```sh
cargo install spark-sql-conformance --locked
curl -fsSLO https://mag1cfrog.github.io/spark-sql-conformance/sqlite_hex.py
spark-sql-conformance run --case scalar.math.hex/01 --ansi true -- python3 sqlite_hex.py
```

The CLI exits with code 1 and reports the mismatch.

```text
ValueMismatch: after sorting, row 1, column 1 expected "11", got "3137"
```

## Test your engine

[Call the Rust library](https://mag1cfrog.github.io/spark-sql-conformance/rust/)
or [write an adapter in any language](https://mag1cfrog.github.io/spark-sql-conformance/adapters/).
To check only queries where Spark returns rows, start with
[`--profile data`](https://mag1cfrog.github.io/spark-sql-conformance/profiles/).
