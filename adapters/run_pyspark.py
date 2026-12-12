# /// script
# requires-python = ">=3.10"
# dependencies = ["pyspark==4.2.0"]
# ///
"""From conformance/, run `cargo run --locked -- --suite all uv run --script adapters/run_pyspark.py`."""

import base64
import datetime
import decimal
import json
import logging
import os
import sys
import time

import pyspark
from pyspark.errors import PySparkException
from pyspark.logger import PySparkLogger
from pyspark.sql import SparkSession
from pyspark.sql.functions import unix_micros
from pyspark.sql.types import ArrayType, BinaryType, MapType, StructType


# Match the typed capture in benches/fourth_order/registration_review/reference.py.
def value(v, typ):
    if v is None:
        return None
    if isinstance(typ, StructType):
        return [value(x, f.dataType) for x, f in zip(v, typ.fields, strict=True)]
    if isinstance(typ, MapType):
        pairs = [[value(k, typ.keyType), value(x, typ.valueType)] for k, x in v.items()]
        return sorted(pairs, key=lambda x: json.dumps(x[0], sort_keys=True))
    if isinstance(typ, ArrayType):
        return [value(x, typ.elementType) for x in v]
    if isinstance(typ, BinaryType):
        return base64.b64encode(v).decode("ascii")
    if isinstance(v, datetime.timedelta):
        return (v.days * 86400 + v.seconds) * 1000000 + v.microseconds
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, float):
        return v.hex()
    if isinstance(v, (int, str, bool)):
        return v
    if hasattr(v, "toJson"):
        return json.loads(v.toJson())
    raise TypeError("No ordinary value comparator for this type")


def typed_rows(frame, types):
    try:
        schema = frame.schema
        records = frame.collect()
    except PySparkException as exc:
        # PySpark cannot materialize calendar and year-month intervals.
        if exc.getCondition() != "NOT_IMPLEMENTED" or not all(
            isinstance(t, str) and t.startswith("interval") for t in types
        ):
            raise
        names = [f"c{i}" for i in range(len(types))]
        raw = frame.toDF(*names)._jdf.toJSON().collectAsList()
        return [[row.get(name) for name in names] for row in map(json.loads, raw)]
    return [
        [value(cell, field.dataType) for cell, field in zip(row, schema, strict=True)]
        for row in records
    ]


def scalar_text(cell):
    if isinstance(cell, bool):
        return "true" if cell else "false"
    if isinstance(cell, (bytes, bytearray)):
        return base64.b64encode(cell).decode("ascii")
    if isinstance(cell, list):
        return json.dumps(cell, default=scalar_text, separators=(",", ":"))
    return None if cell is None else str(cell)


def text_rows(frame, schema):
    # Python's local fromtimestamp() can overflow at 0001-01-01 even in UTC.
    # Keep the original schema and collect UTC instants as signed microseconds.
    timestamps = [i for i, column in enumerate(schema) if column["type"] == "timestamp"]
    if timestamps:
        names = [f"c{i}" for i in range(len(schema))]
        frame = frame.toDF(*names).select(
            *(unix_micros(name) if i in timestamps else name for i, name in enumerate(names))
        )
    epoch = datetime.datetime(1970, 1, 1)
    for row in frame.collect():
        cells = list(row)
        for i in timestamps:
            if cells[i] is not None:
                cells[i] = epoch + datetime.timedelta(microseconds=cells[i])
        yield [scalar_text(cell) for cell in cells]


def evaluate(spark, sql, documented):
    start = time.time_ns() // 1000
    types = None
    try:
        frame = spark.sql(sql)
        if documented:
            # Read the JVM schema even for types that Python cannot collect.
            fields = json.loads(frame._jdf.schema().json())["fields"]
            types = [field["type"] for field in fields]
            rows = typed_rows(frame, types)
            return {
                "result": {"types": types, "rows": rows},
                "window_us": [start, time.time_ns() // 1000],
            }
        schema = []
        for field in frame.schema:
            typ = field.dataType
            name = typ.simpleString() if isinstance(typ, ArrayType) else typ.jsonValue()
            schema.append({"name": field.name, "type": name})
        rows = list(text_rows(frame, schema))
        return {"result": {"schema": schema, "rows": rows}}
    except PySparkException as exc:
        failure = {"error": exc.getCondition() or str(exc)}
        if types is not None:
            failure["types"] = types
        return failure


def execute(spark, request):
    mode = None
    documented = request.get("suite") == "documented"
    for case in request["cases"]:
        if mode != case["ansi"]:
            mode = case["ansi"]
            spark.conf.set("spark.sql.ansi.enabled", str(mode).lower())
            for name, sql in request["tables"].items():
                spark.sql(sql).createOrReplaceTempView(name)
        yield {"id": case["id"], "ansi": mode, **evaluate(spark, case["sql"], documented)}


def main():
    request = json.load(sys.stdin)
    # Python converts collected timestamps using the process time zone.
    os.environ["TZ"] = request["timezone"]
    if hasattr(time, "tzset"):
        time.tzset()
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", request["timezone"])
        .getOrCreate()
    )
    try:
        version = request["spark_version"]
        if pyspark.__version__ != version or spark.version != version:
            raise RuntimeError(
                f"Expected {version}, got PySpark {pyspark.__version__} and Spark {spark.version}"
            )
        if request.get("suite") in ("documented", "apache"):
            # Error cases report their condition through the protocol. Avoid
            # printing the same stack traces for every expected failure.
            spark.sparkContext.setLogLevel("FATAL")
            PySparkLogger.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL)
        observations = list(execute(spark, request))
    finally:
        spark.stop()
    json.dump(observations, sys.stdout, allow_nan=False)


if __name__ == "__main__":
    main()
