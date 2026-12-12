# CLI reference

```text
spark-sql-conformance run [OPTIONS] -- PROGRAM [ARGS...]
spark-sql-conformance reference [OPTIONS]
spark-sql-conformance --python-helper > spark_sql_conformance.py
```

By default `run` starts your [adapter](adapters.md) once per selected suite.
Everything after `--` goes to that process. `reference` uses the bundled
PySpark adapter and takes no external program. Both commands default to
all suites and the full profile. The shorthand without `run` defaults
to the registered suite.

The [Python helper](adapters.md#use-the-python-helper) ships with the
[source build](#build-from-source). Export it again when you upgrade the CLI.

## Options

The CLI in 0.1.0 supports the default SQL inputs and batch replies.
For `--inputs` and `--stream-timeout-ms`, [build from source](#build-from-source).

| Option | Effect |
| --- | --- |
| `--suite` | Select `registered`, `documented`, `apache` or `all`. See [coverage](suites.md). |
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
8,973 and saves a report.

```sh
spark-sql-conformance reference --suite registered
spark-sql-conformance reference --format json > reference.json
```

## Build from source

From the [repository](https://github.com/mag1cfrog/spark-sql-conformance)
root, check the available flags without replacing your installed CLI.

```sh
cargo run --locked --features arrow -- --help
```

Use `cargo run --locked --features arrow --` in place of
`spark-sql-conformance` for other commands. To install this build, run
`cargo install --locked --path . --features arrow`.
