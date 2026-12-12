# JSON protocol

Each process reads one JSON object and writes one array of observations.
See [the complete request and reply](adapters.md#follow-one-request) for
a working example.

## Request fields

| Field | Meaning |
| --- | --- |
| `suite` | `documented` or `apache`. An absent field means `registered`. |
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
build the CLI with `cargo install --locked --features arrow spark-sql-conformance`.
Run `spark-sql-conformance run --inputs arrow -- ./my-engine`.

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

Start with a clean session whenever `ansi` or `input_id` changes. Clear
old tables even when the next case has no ID. Register each name using
your SQL parser's case rules, then run the query. Return the same
observations as in SQL mode. A table load failure counts as a
`runner_error` for every affected case.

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

Existing adapters can keep using the suite-specific formats below.
Choose one format for each result.

## Arrow results

If your engine returns Arrow tables, build the CLI with `--features arrow`.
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
per column. Use `null` for each column you want the CLI to infer.
For [queries that read the clock](#documented-results), include `window_us`
alongside `result`.

Invalid base64, truncated streams and incompatible types count as
`runner_error` for that case. Mixing `ipc_base64` and `rows` in one result
or running a CLI built without `arrow` stops the batch without a score.

## Registered and Apache results

Return the executed columns in `result.schema` and rows in `result.rows`.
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

Send rows in execution order. The checker accepts any order for Apache
queries without an outer `ORDER BY`. It always counts duplicates.

- Encode non-null cells as text. Use JSON `null` for SQL NULL and
  `"NULL"` for the four-letter string.
- Use `byte`, `short`, `integer` and `long` for top-level integer types.
  Preserve decimal scale and use lowercase booleans. The checker compares
  finite floats at their declared width without a tolerance.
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
| VARIANT | Decoded JSON value |

For queries that read the clock, include `window_us: [start, end]`
alongside `result`. Record UTC microseconds since the Unix epoch immediately
before and after execution. You can send this field for every query.

## Errors and unsupported queries

Each observation contains exactly one of `result`, `error`, `unsupported`
or `runner_error`. These examples show the three failure shapes.

```json
[
  {"id": "try_element_at.sql#1", "ansi": true, "error": "INVALID_INDEX_OF_ZERO"},
  {"id": "example", "ansi": true, "error": "DIVIDE_BY_ZERO", "types": ["double"]},
  {"id": "example", "ansi": false, "unsupported": "window functions"},
  {"id": "other", "ansi": true, "runner_error": "query timed out"}
]
```

Use the Spark condition for a SQL error. Include `types` if a documented
query resolved its types before it failed. Nine Apache overflow cases
lack a structured condition. Return the underlying
`java.lang.ArithmeticException` even if Spark wraps it in a task failure.

Use `unsupported` when the engine lacks a feature. Use `runner_error`
when the adapter cannot run or convert a case. Both count as failures
in the [report](reports.md).
