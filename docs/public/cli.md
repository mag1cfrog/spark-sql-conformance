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

## Options

| Option | Effect |
| --- | --- |
| `--suite` | Select `registered`, `documented`, `apache`, `regressions` or `all`. See [coverage](suites.md). |
| `--case ID` | Match an exact case ID from a report. |
| `--ansi true` or `--ansi false` | Select one recorded setting. Omit it to run all available settings. |
| `--profile` | Compare [data, schema or full results](profiles.md). |
| `--inputs` | Use `sql` (default) or [Arrow tables](protocol.md#arrow-inputs) with `run`. `reference` always uses SQL. |
| `--format` | Write a [text, JSON or HTML report](reports.md). Default is `text`. |
| `--baseline FILE` | Compare with a [saved JSON report](baseline.md). Only available with `run`. |
| `--stream-timeout-ms N` | Use [ordered JSON Lines replies](protocol.md#stream-results) with a deadline in milliseconds. Only available with `run`. |
| `--help` | Print usage and exit. |
| `--version` | Print the installed version and exit. |

## Rerun a failure

Use the ID and ANSI setting from the report. Quote Apache IDs to keep
the statement number attached. If no case matches, the CLI exits with
code 2 before it starts the executor.

```sh
spark-sql-conformance reference --case empty_rollup --ansi false
spark-sql-conformance run --case 'typeCoercion/native/division.sql#2' \
  -- ./my-engine
```

## Verify a suite with PySpark

Install `uv` and Java 21. Once installed, the CLI works outside the
repository. The first command checks 24 cases. The second checks all
9,757 and saves a report.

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
