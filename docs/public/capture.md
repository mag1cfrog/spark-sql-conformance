# Rebuild PySpark answers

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

Run the [registered and documented suites](cli.md) before accepting a
change. The [Apache suite](apache.md) uses Spark's checked-in golden files.
