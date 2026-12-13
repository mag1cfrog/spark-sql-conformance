# JSON protocol

By default each process reads one JSON object and writes one array of observations.
See [the complete request and reply](adapters.md#follow-one-request) for
a working example.

All suites accept the same [JSON result](#one-result-format-for-all-suites)
or an [Arrow IPC stream](#arrow-results). For a per-query deadline,
[stream replies](#stream-results) in request order.

## Request fields

| Field | Meaning |
| --- | --- |
| `suite` | `documented`, `apache` or `regressions`. An absent field means `registered`. |
| `spark_version` | Spark release used to record the answers. |
| `timezone` | Session time zone, currently `UTC`. |
| `tables` | Map from view name to SQL for the whole suite. |
| `cases` | Array of objects with `id`, `ansi`, `sql` and optional `views`. |

## Apache views

```json
{
  "id": "typeCoercion/native/division.sql#2",
  "ansi": true,
  "sql": "SELECT cast(1 as tinyint) / cast(1 as tinyint) FROM t",
  "views": [{"name":"t","sql":"SELECT 1"}]
}
```

Each `views` array describes all local inputs for that query. Treat a
missing array as empty. When the list changes, clear the previous local
views and register the new ones in order. A later view can reference an
earlier one. The same name can mean different things in different files.
Following this rule also lets you run a single case in isolation.

## Arrow inputs

If your engine can load Arrow tables but fails on a view's setup SQL,
[enable Arrow in the CLI](cli.md#use-arrow-inputs-or-results) and run
`spark-sql-conformance run --inputs arrow -- ./my-engine`.

The request includes `"input_mode": "arrow"`, an empty `tables` object
and a map called `arrow_inputs`. Each case keeps its original `sql`.
Cases that need tables have an `input_id` in place of the view SQL.
Look up that ID to get the complete list of tables for the case. Each
table has a `name` and an `ipc_base64` string.

```python
import base64
import pyarrow as pa

def input_tables(batch, case):
    if "input_id" in case:
        for table in batch["arrow_inputs"][case["input_id"]]:
            stream = base64.b64decode(table["ipc_base64"], validate=True)
            yield table["name"], pa.ipc.open_stream(stream).read_all()
```

Empty tables and tables with TIME or year-month intervals carry the
original Spark schema as UTF-8 JSON in the Arrow schema metadata key
`spark_schema`. Use it to recover the declared precision of TIME. For
example, Arrow stores `time(6)` in `trunc_time_view` as `time64[ns]`.
A month count can represent different interval qualifiers. Preserve
the original qualifier and never convert months to a fixed number of days.

Start with a clean session whenever `ansi` or `input_id` changes. Clear
old tables even when the next case has no ID. Register each name using
your SQL parser's case rules, then run the query. Return the same
observations as in SQL mode. If the engine rejects a table, return
`input_error` for each affected case. If the adapter fails to read the
stream, return `runner_error`.

Arrow carries physical types. For example, a year-month interval uses
the months field of `MonthDayNano`. Use SQL inputs to test how the
engine infers Spark types from view definitions.

## One result format for all suites

Return the column names, Spark JSON types and rows in execution order.
This example uses the same `empty_rollup` query as the next section.

```json
{
  "id": "empty_rollup",
  "ansi": false,
  "result": {
    "names": ["n", "total"],
    "types": ["long", "long"],
    "rows": [[0, null]]
  }
}
```

Include `names` and `types` even when `rows` is empty. Use the
[documented cell encodings](#documented-results) with one change. Send
finite floats as JSON numbers and special values as `"nan"`, `"inf"` or
`"-inf"`. For `array<string>`, send the type as
`{"type":"array","elementType":"string","containsNull":false}` if the
element type forbids nulls. Send the cell as a JSON array.

For `timestamp`, send UTC values such as `2020-01-02T03:04:05Z`.
The checker also accepts `+00:00` or no suffix. Convert other offsets to
UTC first. For `timestamp_ntz`, send the local date and time without a
zone.

You can also use the suite-specific formats for
[registered, Apache and regression queries](#registered-apache-and-regression-results) or
[documented examples](#documented-results). Choose one format per result.

## Arrow results

If your engine returns Arrow tables, [enable Arrow in the CLI](cli.md#use-arrow-inputs-or-results).
For Spark `VARIANT` buffers, use `--features arrow-variant`. It includes `arrow`.
You can return an Arrow result with either SQL or Arrow inputs. The
`--inputs` flag only controls how the adapter receives tables.

Write one uncompressed Arrow IPC stream per query. Include the schema
even when the query returns no rows. This Python example takes a PyArrow
table and returns the observation for one case.

```python
import base64
import pyarrow as pa

def observation(case, table):
    buf = pa.BufferOutputStream()
    with pa.ipc.new_stream(buf, table.schema) as writer:
        writer.write_table(table)
    encoded = base64.b64encode(buf.getvalue()).decode("ascii")
    return {"id": case["id"], "ansi": case["ansi"],
            "result": {"ipc_base64": encoded}}
```

The CLI infers types from the schema. If your engine knows a Spark type
that Arrow leaves ambiguous, add `result.types` with one Spark JSON type
per column. Use `null` for each column you want the CLI to infer. For
example, `["string collate UTF8_LCASE", null]` preserves the first
column's collation and infers the second column's type. Supply the
collation from the executed plan. An unannotated Arrow string stays
`string` even when the reference uses a collation.
For [queries that read the clock](#documented-results), include `window_us`
alongside `result`.

Invalid base64, truncated streams and incompatible types count as
`runner_error` for that case. Mixing `ipc_base64` and `rows` in one result
or running a CLI built without `arrow` stops the batch without a score.

## Registered, Apache and regression results

Use this format for `registered`, `apache` and `regressions`. Return the
executed columns in `result.schema` and rows in `result.rows`.
The example below is a single observation. Wrap all observations in an array.

```json
{
  "id": "empty_rollup",
  "ansi": false,
  "result": {
    "schema": [{"name": "n", "type": "long"}, {"name": "total", "type": "long"}],
    "rows": [["0", null]]
  }
}
```

You can keep diagnostic fields such as `result.elapsed_ms` in this
format. Do not combine `schema` with `names`, `types` or `ipc_base64`.

Send rows in execution order. The checker accepts any order for Apache
queries without an outer `ORDER BY` and regression cases marked
`unordered` in the fixture. It always counts duplicates.

- Encode non-null cells as text. Use JSON `null` for SQL NULL and
  `"NULL"` for the four-letter string.
- Use `byte`, `short`, `integer` and `long` for top-level integer types.
  Use lowercase booleans and preserve decimal scale. For example, both
  `0E-16` and `0.0000000000000000` represent zero at scale 16. The checker
  compares finite floats at their declared width. The default is exact.
  [Floating-point bounds](profiles.md#check-floating-point-differences)
  change the comparison only. Send the original values in either mode.
- Encode binary as base64 and dates as `YYYY-MM-DD`. Use UTC for timestamps,
  with a space between date and time and six fractional digits when
  microseconds are nonzero.
- Encode an `array<int>` or `array<timestamp>` cell as a compact JSON
  string such as `"[2,null,1]"`. Keep element order. Quote timestamp
  elements and use the same UTC format as scalar timestamps.
- For other Apache complex values, use Spark's `simpleString` type and
  `HiveResult` text. Keep field names, interval units, collation and nested
  element order. A `struct<a:int>` containing 1 has the text `{"a":1}`.

## Documented results

Send Spark JSON types in column order in `result.types`. The checker
ignores row order and counts duplicates.

```json
{
  "id": "aggregate.aggregate.any/01",
  "ansi": false,
  "result": {"types": ["boolean"], "rows": [[true]]}
}
```

| Value | Encoding |
| --- | --- |
| Integers and booleans | Native JSON values |
| Decimals | Strings that preserve scale |
| Floats | Strings in Python's `float.hex()` format |
| Binary | Base64 |
| Dates and times | ISO format |
| Arrays and structs | Ordered lists |
| Maps | Lists of key-value pairs |
| Day-time intervals | Microseconds |
| Calendar and year-month intervals | Spark's JSON text |
| VARIANT | Decoded JSON value, with the null rule below |

In a VARIANT column, send `null` for SQL NULL and `{"$variant":null}` for
the result of `parse_json('null')`. Leave nulls inside JSON arrays and
objects alone. If the JSON object itself has just one key named
`$variant`, wrap it once. For example, the object `{"$variant":1}`
becomes `{"$variant":{"$variant":1}}`. This applies to the shared JSON
format and documented results. With [`arrow-variant`](cli.md#use-arrow-inputs-or-results),
the CLI distinguishes SQL NULL from JSON null in Spark's Arrow buffers.

Keep every digit of a VARIANT number. If your JSON library rounds
decimals, send the original JSON text in `$variant`, for example
`{"$variant":"6.12000000000000001"}`. In Rust, use
`SqlResult::variant_json` on the original text before parsing it into a
`serde_json::Value`. Object key order is ignored. Array order matters.

For queries that read the clock, include `window_us: [start, end]`
alongside `result`. Record UTC microseconds since the Unix epoch immediately
before and after execution. You can send this field for every query.

## Errors and unsupported queries

Each observation contains exactly one outcome. For example, your adapter
can report a SQL error, a missing feature or a failure outside the query.

```json
[
  {"id": "try_element_at.sql#1", "ansi": true, "error": "INVALID_INDEX_OF_ZERO"},
  {"id": "example", "ansi": true, "error": "division by zero", "condition": "DIVIDE_BY_ZERO", "types": ["double"]},
  {"id": "example", "ansi": false, "unsupported": "window functions"},
  {"id": "load", "ansi": true, "input_error": "engine rejected a view"},
  {"id": "crash", "ansi": true, "engine_error": "executor panicked"},
  {"id": "slow", "ansi": true, "timeout": "query exceeded 30 s"},
  {"id": "other", "ansi": true, "runner_error": "adapter lost its connection"}
]
```

For a SQL error, send the Spark code in `error`, or send the original
message in `error` and the engine's code in `condition`. When you omit
`condition`, the CLI recognizes a code in square brackets only at the
start of the message, as in `[DIVIDE_BY_ZERO] division by zero`.
An explicit `condition` takes precedence. Send it without brackets.
The report keeps the original message in `sql_diagnostics` whenever
the CLI extracts or receives a separate code.

Include `types` if a documented query resolved its types before it failed.
Nine Apache overflow cases lack a structured condition. Return the underlying
`java.lang.ArithmeticException` even if Spark wraps it in a task failure.

Only `error` can match an expected SQL error. The other [failure
kinds](reports.md#failure-kinds) always count as failures.

## Stream results

The CLI sets `SPARK_SQL_CONFORMANCE_STREAM` to `1` for streaming and
`0` for batch output. The [Python helper](adapters.md#use-the-python-helper)
reads this variable for you.

Use `run --stream-timeout-ms 30000 -- ./my-engine` if a query can hang or
crash the process. The adapter still reads a single request. After reading
it and initializing the engine, write one line containing `{"ready":true}`.
Then write and flush one observation per line in request order.

```python
import json
import sys

def run(execute):
    request = json.load(sys.stdin)
    print('{"ready":true}', flush=True)
    for case in request["cases"]:
        reply = execute(request, case)
        print(json.dumps(reply, allow_nan=False), flush=True)
```

Finish each reply before starting the next query. If the process crashes
or misses the deadline, the CLI records `engine_error` or `timeout` for
the next outstanding case. It starts a new adapter with the remaining
cases and their inputs. Initialize a fresh session on every launch.

Choose a limit long enough for startup and shutdown. Each has its own
deadline. A missing ready line, an ordinary nonzero exit, a shutdown
failure or an invalid reply stops the run with exit code 2 and no score.
On Unix the CLI stops the worker's process group on timeout. On other
platforms it stops the direct child.
