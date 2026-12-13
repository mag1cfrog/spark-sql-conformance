# Import Apache golden files

A golden file records the output Spark expects for a SQL test script.
The importer pairs each query with its recorded answer. The
[coverage table](suites.md) counts queries, including expected errors.

Use [the reference tool](capture.md) to import another Spark release
or compare two versions. The commands below inspect the bundled
Spark 4.2.0 selection.

## Verify the checked-in selection

Set `SPARK_SRC` to a Spark v4.2.0 checkout. Run these commands from the
conformance repository root with Python 3.10 or later.

```sh
sql_tests="$SPARK_SRC/sql/core/src/test/resources/sql-tests"
python3 -B fixtures/import_apache.py "$sql_tests" --check
python3 -B fixtures/apache_inventory.py --check "$sql_tests" --require-complete
```

These checks read files without starting Spark. A result of **107/107**
means the suite includes every eligible file. The
[inventory](#check-import-coverage) explains why the other 242 files
are deferred.

## Rebuild the fixtures

The last command needs Java 21 and `uv`. It runs the imported SQL
against PySpark.

```sh
sql_tests="$SPARK_SRC/sql/core/src/test/resources/sql-tests"
python3 -B fixtures/import_apache.py "$sql_tests" --all-eligible
python3 -B fixtures/apache_inventory.py --check "$sql_tests" --require-complete
cargo run --locked -- reference --suite apache
```

The importer checks hashes for the SQL input and golden output, then
matches each statement in sequence. It selects the Java 21 output for
`try_aggregates.sql`. A conversion failure stops the batch before writing.
Review `apache-files.txt` and `apache.json` together in
`fixtures/references/4.2.0/`. If the selection changes, [record and
verify a candidate](capture.md) to refresh the Arrow inputs and manifest
before committing the files.
Without flags the importer rebuilds the current file list. Use `--add`
with paths relative to `sql-tests/inputs` to add individual eligible files.

The importer never executes SQL. The reviewed exceptions in
`fixtures/apache_golden.py` recover information lost in Spark's text
format, including blank strings, binary literals and trailing newlines
in XML.

## Match Spark's test session

The reference adapter runs the Apache suite in UTC with ANSI and TIME
enabled. It uses two local workers, four shuffle partitions and the Java
8 date and time API. It disables `ConvertToLocalRelation` to match the
[Spark test session](https://github.com/apache/spark/blob/v4.2.0/sql/core/src/test/scala/org/apache/spark/sql/test/SharedSparkSession.scala#L83-L94).
Changing partitioning or folding the sample inputs early can affect seeded
random values and floating-point aggregates.

## Check import coverage

From the crate directory, use Python 3.10 or later to check import progress
offline. The JSON report lists each file as `imported`, `pending` or
`deferred`. Look up its `group` in `reasons` to see why it belongs there.

```sh
python3 -B fixtures/apache_inventory.py
python3 -B fixtures/apache_inventory.py --format json > inventory.json
```

The suite covers 107 of the 349 default golden files in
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

Count each selected query once, including queries that should raise
errors. A file stays pending when
the importer cannot represent a result yet. Files that need shared test
tables, per-file configuration changes, other scripts or additional
commands are examples of deferred work. The inventory measures imports only.
Use `reference` to check answers against PySpark.

A file can contain a self-contained group of reads followed by writes.
For example, Spark 4.3.0 adds table writes to the end of `time.sql`.
The suite includes the first 300 blocks, which define three
views and run 297 queries. It defers the last nine blocks, including
the reads that depend on those writes. The `read_only_blocks` boundary
applies only to the reviewed hash of both source files. If either file
changes, review the boundary again.

The inventory check exits with code 1 for pending files when you pass
`--require-complete`. Invalid inputs or a mismatch with the snapshot
produce exit code 2.

Adding imports updates the counts automatically. Use `--write` in place
of `--check` only when revising the snapshot. Review the changes to
`fixtures/references/4.2.0/apache-inventory.json` for dependencies that the SQL syntax
alone cannot reveal.
