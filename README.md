# Spark SQL conformance

Run the same SQL against different engines and compare their answers with
Apache Spark 4.2.0. The crate includes queries, input tables and expected
results. You only need Spark to verify the reference answers.

## Check the reference answers

Install the CLI from the repository root with Cargo. To check the
reference answers, put `uv` and Java on your path. The CLI runs Spark
locally. Use Java 21 for the Apache suite. On the first run, `uv` downloads
PySpark 4.2.0.

```sh
cargo install --locked --path .
spark-sql-conformance reference --suite registered
spark-sql-conformance reference --format json > reference.json
```

The binary includes the PySpark script and all three suites. Once installed,
you can run it outside the checkout. A full reference run should pass all
8,973 executions. Of these, 6,968 expect rows and 2,005 expect a specific SQL
error. Some examples share the same SQL or run twice under different ANSI
settings. The three suites contain 7,420 distinct SQL statements.

| Suite | Executions | What the suite checks |
| --- | ---: | --- |
| `registered` | 24 | 12 queries over two input tables, with ANSI mode off and on |
| `documented` | 2,864 | 1,432 documented examples in both ANSI modes |
| `apache` | 6,085 | Queries from 107 Apache Spark golden files, with ANSI mode on |

Both `reference` and `run` default to `--suite all`. The documented examples
include Spark's built-in function examples and extra calls for aliases,
operators and optional arguments.

The Apache suite covers the complete [0.1 selection](#track-apache-imports-for-01)
from Spark's SQLQueryTestSuite. Of the 6,085 queries, 4,264 expect rows
and 1,821 expect errors. Query IDs retain the upstream statement numbers,
including gaps for view setup and cleanup.

To verify the conversion against a Spark v4.2.0 checkout, run the following
from the crate directory.

```sh
python3 fixtures/import_apache.py "$SPARK_SRC/sql/core/src/test/resources/sql-tests" --check
```

Use a failure's exact ID to rerun one query. Omit `--ansi` to run every
available mode. If no case matches, the CLI exits with code 2 before
starting the engine.

```sh
spark-sql-conformance reference --case empty_rollup --ansi false
spark-sql-conformance run --case 'typeCoercion/native/division.sql#2' -- ./my-engine
```

## Choose a profile

For a read-only engine, start with `data` to see which queries return the
same types and rows as Spark. Use `schema` if callers also look up columns
by name. Both `run` and `reference` accept `--profile` and default to `full`.

| Profile | Executions across all suites | What must match |
| --- | ---: | --- |
| `data` | 6,968 | Column count, types in column order and row contents |
| `schema` | 6,968 | Everything in `data` plus recorded top-level column names |
| `full` | 8,973 | Everything in `schema` plus Spark's expected SQL errors |

```sh
spark-sql-conformance run --profile data --format html -- ./my-engine > data.html
spark-sql-conformance run --profile schema --format json -- ./my-engine > schema.json
spark-sql-conformance reference --profile data
```

The checker selects queries from Spark's answers before it starts the
executor. An empty result or a row of nulls still counts as a successful
Spark query. If your engine reports an error or lacks a feature for such
a query, the case fails in every profile. Each ANSI setting counts separately.
Use `full` to catch queries where Spark raises an error and your engine
returns rows.

Only `data` ignores top-level names. It still checks nested field names,
decimal precision and scale, nulls, duplicate rows and each suite's ordering
rules. Renaming a column cannot hide an incorrect value. The documented
examples have no recorded top-level names, so `data` and `schema` give
the same verdicts for that suite. Send the same complete results in all
profiles.

## Test an engine from Rust

Call `Suite::run` with an existing session. Use `Suite::run_async` for an
async callback. Set the session time zone, register the input views, then
apply each query's ANSI setting before executing its SQL.

```rust
use spark_sql_conformance::{Outcome, Query, QueryResult, registered_queries};
use std::error::Error;

fn check(
    mut register_view: impl FnMut(&str, &str),
    execute: impl FnMut(Query<'_>) -> Result<Outcome<QueryResult>, Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    let suite = registered_queries()?;
    assert_eq!(suite.timezone, "UTC"); // Use a UTC session.
    for (name, sql) in &suite.tables {
        register_view(name, sql);
    }
    let report = suite.run(execute)?;
    println!("{}", serde_json::to_string(&report)?);
    assert!(report.is_success(), "{:?}", report.failures());
    Ok(())
}
```

Return SQL errors as `Ok(Outcome::Failure { error, types })`. Use
`Outcome::Unsupported` for missing engine features and
`Outcome::RunnerError` if a single query could not run or its result could
not be converted. Returning an outer `Err` stops the suite.

For `apache_queries()`, the callback also receives `query.views`. Register
them in order using each view's `name` and `sql`. Start with a clean
session whenever the list changes, including when it becomes empty.
Consecutive queries with identical views can reuse a session.

Call `suite.with_profile(Profile::Data)` to borrow a filtered view. It
supports `run`, `run_async` and `check_batch`. The original suite keeps
all its cases and uses `Profile::Full`. For an external batch, send only
the queries from the view and check the replies against that same view.
Use `report.profile()` to check the profile after a run.

```rust
use spark_sql_conformance::{Profile, apache_queries};

let suite = apache_queries()?;
let data = suite.with_profile(Profile::Data);
let queries: Vec<_> = data.cases().map(|case| case.query()).collect();
assert!(!queries.is_empty());
assert!(queries.len() < suite.cases.len());
# Ok::<(), serde_json::Error>(())
```

If your engine produces Arrow 58 record batches, enable the optional
`arrow` feature. Use `Outcome::from_batch` for one batch or
`Outcome::from_arrow` with a schema and zero or more batches. For documented
examples, `Outcome::from_arrow_with_types` accepts the engine's Spark JSON
types when the Arrow schema alone cannot express them. Supply the types
from the executed plan. Copying reference types would hide type mismatches.

For Spark VARIANT columns, enable `arrow-variant`. This feature includes
`arrow` and uses the Apache Parquet Variant decoder for Spark's `value` and
`metadata` buffers. If you use the JSON protocol, return the decoded JSON
value directly.

## Test an engine from another language

Point the CLI at a program that can execute SQL. The CLI starts one process
per suite. It writes one JSON request to stdin, closes stdin and reads one
JSON array from stdout. Send logs to stderr. Arguments after the program
name go to your program unchanged.

```sh
spark-sql-conformance run --suite registered -- ./my-engine
spark-sql-conformance run --format json -- python3 my_engine.py > report.json
```

The program receives the SQL and session inputs. The Rust checker keeps
the answers. Here is a request shortened to one documented example.

```json
{
  "suite": "documented",
  "spark_version": "4.2.0",
  "timezone": "UTC",
  "tables": {},
  "cases": [
    {
      "id": "aggregate.aggregate.any/01",
      "ansi": false,
      "sql": "SELECT any(col) FROM VALUES (true), (false), (false) AS tab(col)"
    }
  ]
}
```

For each entry in `tables`, create a view with that name using the supplied
SQL. The `registered` request omits `suite` and provides two tables.
Return one observation per `(id, ansi)` pair in any order.

```json
[
  {"id":"aggregate.aggregate.any/01","ansi":false,"result":{"types":["boolean"],"rows":[[true]]}}
]
```

### Set up Apache views

Apache cases supply their local inputs in an optional `views` array.
An older executor that registers only the suite-wide `tables` will miss
these inputs. For example, this case needs a view named `t`.

```json
{
  "id": "typeCoercion/native/division.sql#2",
  "ansi": true,
  "sql": "SELECT cast(1 as tinyint) / cast(1 as tinyint) FROM t",
  "views": [{"name":"t","sql":"SELECT 1"}]
}
```

Treat a missing array as empty. Each list describes all the inputs for
that query. When the list changes, clear the previous local views and
register the new ones in array order. A later view can reference an earlier
one. The same name can mean different things in different files. Applying
this rule also makes a single `--case` run independent of earlier queries.

### Encode results

- For `registered` and `apache`, return columns and rows in execution order.
  The checker accepts any row order for Apache queries without an outer
  `ORDER BY`. It always counts duplicates. Encode non-null cells as text,
  including decimal scale and lowercase booleans. Use base64 for binary data
  and `YYYY-MM-DD` for dates. Use UTC for timestamps, with a space between
  date and time and six fractional digits when microseconds are nonzero.
  Use JSON `null` for SQL NULL and `"NULL"` for the four-letter string.
  Finite floats compare at their declared width, without a tolerance.
  For `array<int>` and `array<timestamp>`, the cell is a
  compact JSON string such as `"[2,null,1]"`. Keep array elements in order.
  Write timestamp elements as quoted UTC strings in the same format as
  scalar timestamps.
- For other Apache complex values, use Spark's `simpleString` type and
  `HiveResult` text. Preserve field names, interval units, collation and
  nested element order. For example, a `struct<a:int>` cell containing 1
  has the text `{"a":1}`. Use `byte`, `short`, `integer` and `long` for
  top-level integer types. The optional Arrow helper covers only a subset
  of these Apache types. Return a `QueryResult` directly for other types.
- For `documented`, return Spark JSON types in column order. The checker
  compares rows without regard to order and counts duplicates. Keep
  integers and booleans as JSON values. Encode decimals as strings, floats
  with Python's `float.hex()`, binary as base64 and dates and times in ISO
  format. Use ordered lists for arrays and structs, and lists of key-value
  pairs for maps. Day-time intervals use microseconds. Calendar and
  year-month intervals use Spark's JSON text.
- For clock queries, include `window_us: [start, end]` alongside `result`.
  Record UTC microseconds since the Unix epoch around query execution.
  You can send this field for every query. Rust callbacks time queries
  automatically.
- For a SQL error, return the Spark condition in `error`. Nine Apache
  overflow cases have no structured condition. Return the underlying
  `java.lang.ArithmeticException` for those cases, even if Spark wraps
  it in a task failure. Include `types` if a documented query resolved
  its types before it failed. If the
  engine lacks a feature or the program could not run a case, report the
  reason in `unsupported` or `runner_error`.

These are examples of individual observations across the suites.

```json
[
  {"id":"empty_rollup","ansi":false,"result":{"schema":[{"name":"n","type":"long"},{"name":"total","type":"long"}],"rows":[["0",null]]}},
  {"id":"try_element_at.sql#1","ansi":true,"error":"INVALID_INDEX_OF_ZERO"},
  {"id":"example","ansi":true,"error":"DIVIDE_BY_ZERO","types":["double"]},
  {"id":"example","ansi":false,"unsupported":"window functions"},
  {"id":"other","ansi":true,"runner_error":"query timed out"}
]
```

## Read the report

Open an HTML report locally to filter results by suite, ANSI setting
or failure kind. Expand a query to compare the Spark answer and engine
reply. The file embeds the SQL, input views and returned data. Treat it
as you would the results themselves. Filters only change the list on screen.

`--format json` writes one object to stdout with `report_version`, `profile`,
`summary`, `coverage`, `row_comparison` and a `suites` array. Each suite includes
its name, profile, Spark version, `suite_sha256`, summary, coverage and
failures in query order. Each failure records `id`, `ansi`, `kind` and `reason`. Coverage gives
the number passed and the total for `expected_rows` and `expected_sql_error`
separately. The selected profile determines which cases count as passes.

For the whole run and each suite, `row_comparison` gives the number of
queries Spark ran successfully (`total`), how many passed each check
(`data_passed` and `schema_passed`) and how many differed only in top-level
names (`column_names_only`). The checker uses the same replies for both
scores. A query with differences in both names and values fails both
checks and does not count toward `column_names_only`.

`compatibility_percent` is 100 times the number of passes divided by the
number of executions. Each failed case counts once as `value_mismatch`,
`type_mismatch`, `error_mismatch`, `unsupported` or `runner_error`. A missing
reply counts as a runner error. A matching SQL error and any required
types count as a pass.

The default exit codes apply to both `run` and `reference`.

| Exit code | Meaning |
| ---: | --- |
| 0 | Every case passed. |
| 1 | The report is complete and at least one case failed. |
| 2 | Usage error, failed process or invalid batch. There is no score. |

Duplicate or unexpected replies and invalid time windows invalidate the
batch. In JSON mode, execution failures produce an `error` field instead
of a partial score. Usage errors go to stderr.

## Check for regressions in CI

Save a reviewed JSON report from your engine as `baseline.json`. Use the
same profile, suite, case and ANSI selection for both runs. Reports saved
before profiles were introduced are valid only for `full`. A baseline includes the
SHA-256 hash of the selected SQL, expected answers, inputs, Spark version
and session time zone. The CLI rejects a different selection or changed
reference data with exit code 2.

```sh
spark-sql-conformance run --baseline baseline.json --format json -- ./my-engine > current.json
```

With `--baseline`, `run` reports the score for the selected profile.
The additional `comparison` object lists `regressions` (pass to failure),
`fixes` (failure to pass) and `changed_failures` (different failure kind).
It also counts `unchanged_failures`. A change to the reason text alone
does not change the verdict.

The command exits with code 1 for any regression, changed failure kind or
current runner error. It exits with code 0 if all remaining failures match
the baseline. Text output omits repeated known failures. The `reference`
command requires every selected case to pass.

## Rebuild the PySpark fixtures

Run these commands from the repository root with Python 3.10 or later,
`uv` and Java 21. The registered query script updates its fixture in place.
The documented example script writes to a path you choose so you can
review the results before replacing the snapshot.

```sh
uv run --script fixtures/capture_registered_queries.py
git diff -- fixtures/registered-queries.json
mkdir -p target
python3 fixtures/capture_documented.py target/documented.json
diff -u fixtures/documented.json target/documented.json
```

`fixtures/documented-queries.json` contains the 1,432 example IDs and SQL
statements. The capture script runs each statement with ANSI off and on.
Expect 12 clock values to change on each run. Keep the original samples
when only the clock changed, since replacing them changes the baseline
hash. To check the live values against the execution time of each query,
run `cargo run --locked -- reference --suite documented`.

## Import Apache golden files

Set `SPARK_SRC` to a Spark v4.2.0 checkout. From this crate's directory,
rebuild and verify the full 0.1 selection with Python 3.10 or later.

```sh
sql_tests="$SPARK_SRC/sql/core/src/test/resources/sql-tests"
python3 -B fixtures/import_apache.py "$sql_tests" --all-eligible
python3 -B fixtures/apache_inventory.py --check "$sql_tests" --require-complete
cargo run --locked -- reference --suite apache
```

The importer checks hashes for the SQL input and golden output, then
matches each statement in sequence. It selects the Java 21 output for
`try_aggregates.sql`. A conversion failure stops the batch before writing.
Review `fixtures/apache-files.txt` and `fixtures/apache.json` together.
Without flags the importer rebuilds the current file list. Use `--add`
with paths relative to `sql-tests/inputs` to add individual eligible files.

The importer never executes SQL. The reviewed exceptions in
`fixtures/apache_golden.py` recover information lost in Spark's text
format, including blank strings, binary literals and trailing newlines
in XML. The last command above independently executes the packaged SQL.

The reference adapter runs the Apache suite in UTC with ANSI and TIME
enabled. It uses two local workers, four shuffle partitions and the Java
8 date and time API. It disables `ConvertToLocalRelation` to match the
[Spark test session](https://github.com/apache/spark/blob/v4.2.0/sql/core/src/test/scala/org/apache/spark/sql/test/SharedSparkSession.scala#L83-L94).
Changing partitioning or folding the sample inputs early can affect seeded
random values and floating-point aggregates.

## Track Apache imports for 0.1

From the crate directory, use Python 3.10 or later to check import progress
offline. The JSON report lists each file as `imported`, `pending` or
`deferred`. Look up its `group` in `reasons` to see why it belongs there.

```sh
python3 -B fixtures/apache_inventory.py
python3 -B fixtures/apache_inventory.py --format json > inventory.json
```

The 0.1 target covers 107 of the 349 default golden files in
[Spark 4.2.0](https://github.com/apache/spark/tree/v4.2.0/sql/core/src/test/resources/sql-tests).
These files contain 6,085 queries that run in ANSI mode and UTC, either
on their own or with sample data defined by local temporary views.
Creating and dropping those views takes 158 more statements. They keep
their original numbers and contribute no queries to the score.
Seven Java 21 output variants share their default file's entry.
`ignored.sql` has no golden output.

The reference session enables the TIME type, so the suite includes
`time.sql` and `typeCoercion/native/implicitTypeCasts.sql`. The golden
answers in `timestamp.sql` depend on a non-UTC session, so the inventory
lists that file as deferred.

Count a file only when the suite includes every query exactly once,
including queries that should raise errors. A file stays pending when
the importer cannot represent a result yet. Files that need shared test
tables, per-file configuration changes, other scripts or additional
commands are examples of deferred work. The inventory measures imports only.
Use `reference` to check answers against PySpark.

To check the inventory and packaged answers against a Spark v4.2.0
checkout, run the following command. Add `--require-complete` to exit
with code 1 if any target file is pending. Invalid inputs or a mismatch
with the snapshot produce exit code 2.

```sh
python3 -B fixtures/apache_inventory.py --check "$SPARK_SRC/sql/core/src/test/resources/sql-tests"
```

Adding imports updates the counts automatically. Use `--write` in place
of `--check` only when revising the snapshot. Review the changes to
`fixtures/apache-inventory.json` for dependencies that the SQL syntax
alone cannot reveal.

## Export SQLLogicTest

From the crate directory, export the registered queries for the
[Apache DataFusion Spark runner](https://github.com/apache/datafusion-spark/tree/main/crates/sqllogictest/scripts).

```sh
cargo run --locked --example export_slt > analytics.slt
```

SQLLogicTest type letters group integer widths and decimal precisions.
Use the Rust checker when you need exact types and column names.
