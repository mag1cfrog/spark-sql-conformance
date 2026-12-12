# Read a report

Open the [sample report](sample-report.html) and expand the query.
The two result panels show the same column type, `string`, but different
values, `11` and `3137`. This counts as a value mismatch even in the
`data` profile.

## Find a failure

```sh
spark-sql-conformance run --format html -- ./my-engine > report.html
```

Open `report.html` locally. Search by SQL or case ID, or filter by
suite, ANSI setting and failure kind. Filters change the list on screen
without changing the scores. The file embeds the queries, input views
and returned data. Share it only with people who can see those results.

To rerun a case, copy its ID and ANSI setting into the
[CLI](cli.md#rerun-a-failure).

## Read the scores

`compatibility_percent` is 100 times the number of passes divided by
the number of executions in the selected [profile](profiles.md).
Each ANSI setting counts separately. A matching SQL error counts as a
pass when the condition and any required types match.

The `--format json` option writes one object to stdout.

| Field | Contents |
| --- | --- |
| `report_version` | Version of the JSON report format |
| `profile` | Selected comparison profile |
| `input_mode` | `sql` if the engine builds the views, `arrow` if it loads [tables prepared by Spark](protocol.md#arrow-inputs). Treat a missing field in 0.1.0 reports as `sql`. |
| `summary` | Pass count, total, percentage and failures by kind |
| `coverage` | Separate passed and total counts for `expected_rows` and `expected_sql_error` |
| `row_comparison` | Scores for successful Spark queries using the same engine replies |
| `suites` | One entry per suite with its name, profile, Spark version, `suite_sha256`, summary, coverage, row comparison and failures |

Within `row_comparison`, `total` counts queries for which Spark returned
rows. Compare `data_passed` with `schema_passed` to see how many failures
come from top-level column names alone. The difference appears in
`column_names_only`. A query with both a wrong name and a wrong value
fails both checks and contributes nothing to that difference.

## Failure kinds

Each failed case contributes once. The JSON `failures` list follows
query order and gives `id`, `ansi`, `kind` and `reason`.

| Kind | What to check |
| --- | --- |
| `value_mismatch` | Values, nulls, row order and duplicates |
| `type_mismatch` | Column count, types or recorded names |
| `error_mismatch` | A result where Spark raised an error, an unexpected error or a different error condition |
| `unsupported` | A feature your engine reports as unavailable |
| `input_error` | The engine rejected setup SQL or an Arrow input table |
| `engine_error` | The engine crashed or failed outside normal SQL error handling |
| `timeout` | The query or its setup took too long |
| `runner_error` | A missing reply, a broken adapter or a result conversion failure |

Every selected case stays in the denominator. Check runner errors before
comparing engines. The [source build](cli.md#build-from-source) adds
`input_error`, `engine_error` and `timeout`. The JSON summary omits these
fields when their counts are zero. CLI 0.1.0 cannot distinguish these
failures from other adapter problems.

When updating a Rust adapter from 0.1.0, handle `InputError`, `EngineError`
and `Timeout` in exhaustive matches on `Outcome` and `FailureKind`.
If you construct `Summary` directly, initialize the three new counters
or use `..Summary::default()` for zero counts.

If a filter selects no queries, `Report::is_success()` now returns
`false` for the empty report. In 0.1.0 it returned `true`.
`SparkSuite::run` and `SparkSuite::run_async` reject an empty selection
before calling your engine.

## Exit codes

| Code | Default meaning for `run` and `reference` |
| ---: | --- |
| 0 | Every selected case passed. |
| 1 | The report is complete and at least one case failed. |
| 2 | The CLI could not produce a score. |

A [baseline](baseline.md) can let known failures pass the CI check.
With [streaming](protocol.md#stream-results), a crash or timeout while
the CLI waits for a query reply counts as `engine_error` or `timeout`.
The CLI restarts the adapter for any remaining queries. A completed run
with either failure exits with 1 even if it matches the baseline.

If the adapter fails to start or returns a nonzero exit code, the CLI
exits with 2. Duplicate replies, unexpected replies and invalid time
windows also invalidate the batch. In JSON mode these errors appear in
a top-level `error` field. Usage errors go to stderr.
