# Record a Spark reference

Run these commands from the repository root with Git, Python 3.10 or
later, `uv`, Java 21 and Cargo. You can record a Spark release before
adding it to the Rust library. You do not need an engine checkout.

## Check a bundled release

```sh
python3 fixtures/reference.py diff 4.2.0 4.3.0
python3 fixtures/reference.py verify 4.3.0 > verified.json
```

`diff` reads local files. `verify` checks the file hashes, rebuilds the
Apache selection and Arrow inputs, then runs the CLI against PySpark.
CI reads `fixtures/references/*/manifest.json` to run this check for
each bundled release. Changes to reference data also trigger a separate
Java run of the Apache suite, as do weekly and pre-release checks.

## Record and verify a candidate

```sh
python3 fixtures/reference.py capture 4.3.0
python3 fixtures/reference.py diff 4.2.0 target/references/4.3.0
python3 fixtures/reference.py verify target/references/4.3.0 > target/verified.json
```

Use an exact release number for a **bundled** reference and a directory
path for a **candidate**. The last command writes a full JSON report.
Check its exit code before relying on the report. A failed source check
or an invalid input can stop verification before the report exists.

`capture` fetches the matching Apache Spark tag and caches a sparse
checkout in `target/spark-src/`. To reuse a clean Spark checkout, pass
`--spark-src PATH` to both `capture` and `verify`. The tool checks the
commit and looks for local changes to the SQL tests.

The tool runs Spark locally. Review new SQL and the upstream tag before
executing a release you have not checked before. The first run needs
network access for Git, PySpark and PyArrow.

Each capture writes to a new directory. To repeat it without replacing
your first candidate, use `capture 4.3.0 --out target/second-run`.
A failed capture leaves no partial candidate. The manifest records the
Spark revision, the PyArrow version and a SHA-256 digest for each file.

## Review the changes

```sh
python3 fixtures/reference.py diff 4.2.0 target/references/4.3.0 \
  --format json > target/changes.json
```

The report matches queries within each suite by SQL, ANSI mode and
input definitions. If a query occurs several times, it matches identical
answers first. A changed answer can mean different rows, types, column
names, error conditions or ordering rules. Added and removed counts
describe the selection in each reference.

Look at `reused_ids` before investigating a change by case ID. Spark
numbers statements within each file. Inserting a statement can give
an existing ID to a different query. The `apache_files` section shows
which files entered or left the selection and how the other version
classified them.

## What the commands check

- Registered queries come from `capture_registered_queries.py`. The
  documented examples and regression SQL live in
  `fixtures/documented-queries.json` and `fixtures/regression-queries.json`.
  The tool runs both ANSI settings and records fresh answers. It keeps
  the ordering rules for regressions. Adding a new Spark release does
  not automatically add examples for new functions.
- [Apache tests](apache.md) use the matching upstream SQL and golden
  answers. The importer checks source hashes, statement order and every
  selected output. It preserves each release's existing file order.
- The tool rebuilds [Arrow inputs](protocol.md#arrow-inputs) from view
  definitions and checks the bytes again during verification.
- For clock queries, the tool checks each live value against its
  execution window. When the SQL, ANSI setting and result types match,
  it keeps the bundled sample so the clock alone cannot change a baseline.

`verify` checks the candidate against the source inputs, regenerates
the golden selection and runs every query through PySpark again. The
Rust library scores the new observations. A successful capture alone
does not establish that the answers reproduce.

Review the differences before bundling a candidate. These commands leave
the library's default release, the checked-in data and the leaderboard
unchanged.

## Compare Spark releases on the leaderboard

After bundling a release and preparing its leaderboard references, run
the other Spark versions against its SQL. For example, to see how Spark
4.2 handles queries from Spark 4.3, run

```sh
python3 leaderboard/spark_versions.py --reference 4.3.0 --runtime 4.2.0
```

Open the printed HTML report to inspect the differences. Omit both
version flags to run every pair in both directions. Spark releases appear
as unranked comparisons under **SQL inputs**.

Run `python3 leaderboard/spark_versions.py --update` to rerun the pairs
and save their results. Review the changes under `leaderboard/references/`
before committing. CI uses `--check` to compare each outcome and each
mismatched answer with the saved results. The same-version jobs still
require every case to pass.
