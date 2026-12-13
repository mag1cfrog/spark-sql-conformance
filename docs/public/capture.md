# Rebuild PySpark answers

These scripts rebuild the Spark 4.2.0 reference. Run them from the
repository root with Python 3.10 or later, `uv` and Java 21.
The registered query script updates its fixture in place.
The documented example script writes to a path you choose so you can
review the results before replacing the snapshot.

```sh
uv run --script fixtures/capture_registered_queries.py
git diff -- fixtures/references/4.2.0/registered-queries.json
mkdir -p target
python3 fixtures/capture_documented.py target/documented.json
diff -u fixtures/references/4.2.0/documented.json target/documented.json
```

`fixtures/documented-queries.json` contains the 1,432 example IDs and SQL
statements. The capture script runs each statement with ANSI off and on.
Expect 12 clock values to change on each run. Keep the original samples
when only the clock changed, since replacing them changes the baseline
hash. To check the live values against the execution time of each query,
run `cargo run --locked -- reference --suite documented`.

Run the [registered and documented suites](cli.md) before accepting a
change. The [Apache suite](apache.md) uses Spark's checked-in golden files.

## Rebuild Arrow inputs

After changing a view definition, regenerate its [Arrow inputs](protocol.md#arrow-inputs).
`uv` installs the PySpark and PyArrow dependencies listed in the script.
The script runs only the queries that define input views, in dependency
order.

```sh
uv run --script fixtures/capture_arrow_inputs.py
git diff -- fixtures/references/4.2.0/arrow-inputs.json
uv run --script fixtures/capture_arrow_inputs.py --check
```

Each group key covers the Spark version, time zone, ANSI setting and
ordered view names and SQL. CI rebuilds the streams and compares the
bytes. Review the new inputs before updating any Arrow baselines.
