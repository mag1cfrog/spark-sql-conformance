# Catch regressions in CI

If your engine has known differences from Spark, save a reviewed
[JSON report](reports.md) and compare each new run against it.

## Try a known difference

Use the [SQLite example](index.md) to see how the exit code changes.
Run this once locally. Exit code 1 means the report contains the expected
`hex(17)` mismatch.

```sh
spark-sql-conformance run --case scalar.math.hex/01 --ansi true \
  --format json -- python3 sqlite_hex.py > baseline.json
```

Run the same case again with the saved report.

```sh
spark-sql-conformance run --case scalar.math.hex/01 --ansi true \
  --baseline baseline.json --format json -- python3 sqlite_hex.py > current.json
```

This time the CLI exits with **0**. The score is still 0/1, but the
`comparison` object in `current.json` shows that nothing got worse.

```json
{
  "regressions": [],
  "fixes": [],
  "changed_failures": [],
  "unchanged_failures": 1
}
```

## Record a baseline

```sh
spark-sql-conformance run --profile data --format json \
  -- ./my-engine > baseline.json
```

A first run with mismatches exits with code 1. Review the failures and
fix any runner errors before committing the baseline. Exit code 2 means
there is no usable report.

## Check a new build

```sh
spark-sql-conformance run --profile data --baseline baseline.json \
  --format json -- ./my-engine > current.json
```

Keep separate baselines for SQL and Arrow inputs. Use the same profile,
suite, case and ANSI selection. Each suite's SHA-256 hash covers the
selected SQL, expected answers, inputs, Spark version and session time
zone. For Arrow runs it also covers the selected IPC streams. The CLI
rejects a mismatch with exit code 2. Older reports without `input_mode`
use SQL. A missing `profile` means `full`.

## Interpret the comparison

The report still shows the score for the selected profile. The
`comparison` object records four kinds of changes.

| Field | Meaning |
| --- | --- |
| `regressions` | Previously passed, now fails |
| `fixes` | Previously failed, now passes |
| `changed_failures` | Still fails, with a different failure kind |
| `unchanged_failures` | Count of cases that still fail in the same way |

The command exits with code 1 for a regression, a changed failure kind,
an engine error, a timeout or a runner error. It exits with 0 if the only remaining
failures match the baseline. A change in reason text alone leaves the
verdict unchanged. Text output omits repeated known failures.

`reference` always requires every selected case to pass.
