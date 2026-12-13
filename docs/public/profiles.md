# Choose a comparison profile

If you want to know how often a read-only engine returns the right data,
start with `--profile data`. Choose `schema` if an application looks up
columns by name. The default, `full`, also checks the errors Spark raises.

| Profile | Cases in the default reference | What must match |
| --- | ---: | --- |
| `data` | 7,593 | Column count, types in column order and row contents |
| `schema` | 7,593 | Everything in `data` plus recorded top-level column names |
| `full` | 9,757 | Everything in `schema` plus Spark's expected SQL errors |

```sh
spark-sql-conformance run --profile data --format html \
  -- ./my-engine > data.html
spark-sql-conformance run --profile schema --format json \
  -- ./my-engine > schema.json
spark-sql-conformance reference --profile data
```

## What counts as a data failure?

The checker selects cases from Spark's answers before starting your
engine. An empty result or a row of nulls counts as a successful Spark
query. A query your engine rejects still counts in the denominator.

| Your engine's reply | Data | Schema | Full |
| --- | --- | --- | --- |
| Correct rows and types, different recorded column name | Pass | Fail | Fail |
| Correct numbers, different decimal scale | Fail | Fail | Fail |
| Error or unsupported feature where Spark returned rows | Fail | Fail | Fail |
| Correct rows except for a missing duplicate | Fail | Fail | Fail |
| Rows where Spark raised a SQL error | Excluded | Excluded | Fail |
| Same error condition and required types as Spark | Excluded | Excluded | Pass |

Only `data` ignores top-level names. It still checks nested field names,
decimal precision and scale, nulls and each suite's [ordering rules](protocol.md).
The documented examples have no recorded top-level names, so `data` and
`schema` give the same verdicts for that suite.

Send the same complete results in every profile. A single
[full report](reports.md) also shows how many cases passed the data
and schema checks, so you can compare those scores without a second run.
