# CLI reference

Install the CLI with Cargo. If your adapter reads or returns Arrow
tables, use the [Arrow installation command](#use-arrow-inputs-or-results).

```sh
cargo install spark-sql-conformance --locked
```

## Run a check

```text
spark-sql-conformance run [OPTIONS] -- PROGRAM [ARGS...]
spark-sql-conformance reference [OPTIONS]
```

By default `run` starts your [adapter](adapters.md) once per selected suite.
Everything after `--` goes to that process. `reference` uses the bundled
PySpark adapter and takes no external program. Both commands default to
all suites and the full profile. The shorthand without `run` defaults
to the registered suite.

For a Python adapter, export the [helper](adapters.md#use-the-python-helper)
in the same directory as your script.

```sh
spark-sql-conformance --python-helper > spark_sql_conformance.py
```

## Choose a Spark release

Both commands use Spark 4.2.0 by default. To check against Spark 4.3.0,
select that reference when you run your engine or verify the suite.

```sh
spark-sql-conformance run --spark-version 4.3.0 -- ./my-engine
spark-sql-conformance reference --spark-version 4.3.0 --suite registered
```

The CLI bundles each release's SQL and answers. Builds with the `arrow`
feature also include the input tables. Only `reference` starts PySpark.
Save a separate baseline for each release.
An Apache case ID can refer to different SQL in different releases.

## Options

| Option | Effect |
| --- | --- |
| `--spark-version` | Select `4.2.0` (default) or `4.3.0`. |
| `--suite` | Select `registered`, `documented`, `apache`, `regressions` or `all`. See [coverage](suites.md). |
| `--case ID` | Match an exact case ID from a report. |
| `--ansi true` or `--ansi false` | Select one recorded setting. Omit it to run all available settings. |
| `--profile` | Compare [data, schema or full results](profiles.md). |
| `--float-atol N` | Set the absolute [floating-point tolerance](profiles.md#check-floating-point-differences) for `run`. Default is zero. |
| `--float-rtol N` | Set a tolerance relative to the absolute Spark value for `run`. Default is zero. |
| `--inputs` | Use `sql` (default) or [Arrow tables](protocol.md#arrow-inputs) with `run`. `reference` always uses SQL. |
| `--format` | Write a [text, JSON or HTML report](reports.md). Default is `text`. |
| `--baseline FILE` | Compare with a [saved JSON report](baseline.md). Only available with `run`. |
| `--stream-timeout-ms N` | Use [ordered JSON Lines replies](protocol.md#stream-results) with a deadline in milliseconds. Only available with `run`. |
| `--help` | Print usage and exit. |
| `--version` | Print the installed version and exit. |

## Rerun a failure

Match the Spark version first. For example, `time.sql#71` tests a
12-hour clock in Spark 4.3.0 and an invalid time in Spark 4.2.0.
Use the same suite, profile, inputs and ANSI setting as the failed run.

```sh
spark-sql-conformance run --spark-version 4.3.0 --suite apache \
  --profile full --inputs sql --case 'time.sql#71' --ansi true -- ./my-engine
```

In a [JSON report](reports.md#read-the-scores), each entry in `suites`
gives the `spark_version`, suite `name` and failures with their `id` and
`ansi`. Read `profile` and `input_mode` from the top level. If the report
includes `float_tolerance`, pass its `absolute` and `relative` values as
`--float-atol` and `--float-rtol`. If no case matches, the CLI exits
with code 2 before it starts the executor.

## Verify a suite with PySpark

Install `uv` and Java 21. Once installed, the CLI works outside the
repository. The first command checks 24 cases. The second checks all
9,757 cases in the default reference and saves a report.

```sh
spark-sql-conformance reference --suite registered
spark-sql-conformance reference --format json > reference.json
```

## Use Arrow inputs or results

Install the CLI with Arrow support. The same binary accepts SQL inputs
and JSON results.

```sh
cargo install spark-sql-conformance --locked --features arrow
spark-sql-conformance run --inputs arrow -- ./my-engine
```

`--inputs arrow` sends [tables prepared by Spark](protocol.md#arrow-inputs)
instead of SQL view definitions. Your adapter can return
[Arrow results](protocol.md#arrow-results) with either input mode.

If your engine returns Spark `VARIANT` columns in Arrow, install the CLI
with `arrow-variant`. It includes `arrow` and decodes Spark's `value`
and `metadata` buffers.

```sh
cargo install spark-sql-conformance --locked --features arrow-variant
```
