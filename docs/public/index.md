# Compare one query with Spark

Compare engines on the [Spark SQL leaderboard](leaderboard.html).
Choose a Spark release to see its queries and expected answers.

```sql
SELECT hex(17)
```

| Engine | Result | What the engine converts |
| --- | --- | --- |
| Apache Spark 4.2.0 | `11` | The integer 17 in base 16 |
| SQLite | `3137` | The bytes of the text `17`, one byte per digit |

Both engines return a string. The difference only shows up when you
compare the values. [Open the sample report](sample-report.html) and
expand `scalar.math.hex/01` to see both replies.

## Run the comparison

You need Cargo and Python 3 with its standard `sqlite3` module.
The CLI includes Spark's answers, so you can run this without Spark.

Keep `--case` in the command. The example handles only `hex(17)`.
It reports every other query as unsupported, so a full run would
measure the limits of this script.

```sh
cargo install spark-sql-conformance --locked
curl -fsSLO https://mag1cfrog.github.io/spark-sql-conformance/sqlite_hex.py
spark-sql-conformance run --case scalar.math.hex/01 --ansi true \
  -- python3 sqlite_hex.py
```

The [SQLite example](sqlite_hex.py) reads one request on stdin, runs
the SQL in memory and writes a JSON reply. The CLI compares it with
the Spark answer and prints the first difference.

```text
ValueMismatch: after sorting, row 1, column 1 expected "11", got "3137"
```

Exit code **1** means the comparison found a difference. To inspect
the same case in a browser, save the HTML output and open `report.html`.

```sh
spark-sql-conformance run --case scalar.math.hex/01 --ansi true \
  --format html -- python3 sqlite_hex.py > report.html
```

## Run your own SQL engine

- [Run a Rust test](rust.md) or [use an existing session](sessions.md).
- [In another language](adapters.md), write a program that reads SQL and
  returns results over stdin and stdout.
- [Choose a comparison profile](profiles.md) to test just the data, include
  column names, or also check SQL errors.

## Verify the Spark answer with PySpark (optional)

This step needs `uv` and Java 21 on your path. On the first run, `uv`
downloads PySpark 4.2.0. The CLI runs it locally.

```sh
spark-sql-conformance reference --case scalar.math.hex/01 --ansi true
```

You should see `documented: 1/1 passed against Spark 4.2.0`. Omit
`--ansi true` to check the example twice, with ANSI mode off and on.
