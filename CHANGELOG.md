# Changelog

## Unreleased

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
