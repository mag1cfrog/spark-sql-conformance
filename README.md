# Spark SQL Conformance

[![Leaderboard](https://img.shields.io/badge/Leaderboard-5347d9?style=flat-square)](https://mag1cfrog.github.io/spark-sql-conformance/leaderboard.html)
[![User guide](https://img.shields.io/badge/User_guide-08685b?style=flat-square)](https://mag1cfrog.github.io/spark-sql-conformance/)
[![Rust API](https://img.shields.io/badge/Rust_API-345068?style=flat-square)](https://docs.rs/spark-sql-conformance/)
[![crates.io](https://img.shields.io/badge/crates.io-ea7233?style=flat-square)](https://crates.io/crates/spark-sql-conformance)
[![CI](https://img.shields.io/github/actions/workflow/status/mag1cfrog/spark-sql-conformance/ci.yml?style=flat-square&label=CI)](https://github.com/mag1cfrog/spark-sql-conformance/actions/workflows/ci.yml)

Compare your SQL engine with **Apache Spark 4.2.0** on [9,757 test cases](https://mag1cfrog.github.io/spark-sql-conformance/suites/).
The Rust library and CLI include the queries, sample data and expected
answers. You can test your engine without installing Spark.

```sql
SELECT hex(17)
```

**Spark returns `11`. SQLite returns `3137`.** Spark converts the number
to hexadecimal. SQLite encodes the characters `1` and `7` as `31` and `37`.

[Open the report](https://mag1cfrog.github.io/spark-sql-conformance/sample-report.html)
and expand `scalar.math.hex/01` to see both answers.

## Try one query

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
To check just the 7,593 cases where Spark returns rows, start with
[`--profile data`](https://mag1cfrog.github.io/spark-sql-conformance/profiles/).
