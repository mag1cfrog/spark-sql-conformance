# Changelog

## Unreleased

## [0.2.1](https://github.com/mag1cfrog/spark-sql-conformance/compare/v0.2.0...v0.2.1) - 2026-12-14

### Added

- track guide visits and leaderboard interactions with Umami ([#11](https://github.com/mag1cfrog/spark-sql-conformance/pull/11))

## [0.2.0](https://github.com/mag1cfrog/spark-sql-conformance/compare/v0.1.0...v0.2.0) - 2026-12-13

### Added

- compare Spark releases on the SQL leaderboard and in CI ([#10](https://github.com/mag1cfrog/spark-sql-conformance/pull/10))
- compare SQL engines against Spark 4.2 and 4.3 ([#9](https://github.com/mag1cfrog/spark-sql-conformance/pull/9))
- add the Spark SQL leaderboard and 784 regression cases ([#7](https://github.com/mag1cfrog/spark-sql-conformance/pull/7))
- export a Python adapter and unify Spark SQL error matching ([#6](https://github.com/mag1cfrog/spark-sql-conformance/pull/6))
- [**breaking**] run every Spark SQL suite with one adapter and optional Arrow IPC ([#5](https://github.com/mag1cfrog/spark-sql-conformance/pull/5))

### Other

- make the Spark SQL leaderboard easy to find ([#8](https://github.com/mag1cfrog/spark-sql-conformance/pull/8))
- lead with one SQL comparison and publish the user guide with Zensical ([#3](https://github.com/mag1cfrog/spark-sql-conformance/pull/3))

## [0.1.0]

### Added

- Run Spark SQL compatibility tests from Rust or connect a process in
  another language through the CLI's JSON protocol. Rust callers can
  compare Arrow batches with the optional `arrow` feature.
- Check 8,973 executions against Apache Spark 4.2.0. The suite includes
  1,432 documented examples in both ANSI modes, 24 executions over
  sample tables and 6,085 queries from 107 Apache golden files.
- Choose `data`, `schema` or `full` comparisons. The data profile checks
  6,968 expected results, including queries that fail to return rows
  on the engine under test. The full profile also checks 2,005 expected
  SQL errors.
- Save a JSON baseline to detect regressions, browse results in HTML
  or rerun one case by ID. Run `spark-sql-conformance reference` with
  Java 21 and uv to verify all three suites against PySpark.
