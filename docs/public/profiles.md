# Choose a comparison profile

If you want to know how often a read-only engine returns the right data,
start with `--profile data`. Choose `schema` if an application looks up
columns by name. The default, `full`, also checks the errors Spark raises.

| Profile | Spark 4.2.0 | Spark 4.3.0 | What must match |
| --- | ---: | ---: | --- |
| `data` | 7,593 | 7,652 | Column count, types in column order and row contents |
| `schema` | 7,593 | 7,652 | Everything in `data` plus recorded top-level column names |
| `full` | 9,757 | 9,802 | Everything in `schema` plus Spark's expected SQL errors |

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

## Check floating-point differences

Spark might return `240.0` for an aggregate where your engine returns
`239.99999999999997`. By default this counts as a mismatch. To see how
much rounding affects the score, rerun the same selection with a
relative tolerance.

```sh
spark-sql-conformance run --profile data --float-rtol 1e-12 \
  --format html -- ./my-engine > rounding.html
```

In the report, filter by **Data matched within tolerance** to inspect
the cases that changed. The filter appears only when at least one data
match needed the tolerance.

For each finite top-level `FLOAT` or `DOUBLE` value, the checker accepts
`abs(actual - spark) <= atol + rtol * abs(spark)`. Both bounds default
to zero. Choose finite, nonnegative values. The CLI rejects a nonzero
bound that rounds to zero, such as `1e-324`. When Spark returns zero,
only the absolute bound (`--float-atol`) can allow a nonzero result.

These bounds work with all three profiles. Types, nulls, decimals, nested
values, NaNs and infinities keep their usual checks. Unordered results
still need a separate matching row for every duplicate. The
`reference` command always checks Spark's answers exactly.
