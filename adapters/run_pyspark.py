# /// script
# requires-python = ">=3.10"
# dependencies = ["pyspark==4.2.0"]
# ///
"""Run the reference in the repository root with cargo run --locked -- reference."""

import argparse
import base64
import datetime
import decimal
import json
import logging
import os
import sys
import time

import pyspark
from py4j.protocol import Py4JJavaError
from pyspark.errors import PySparkException
from pyspark.logger import PySparkLogger
from pyspark.sql import SparkSession
from pyspark.sql.functions import unix_micros
from pyspark.sql.types import ArrayType, BinaryType, MapType, StructType


def variant_cell(raw):
    # Keep the original JSON text if Python would round a number on output.
    def number(token):
        if not any(c in token for c in ".eE"):
            integer = int(token)
            if -(2**63) <= integer < 2**64:
                return integer
        else:
            value = float(token)
            if decimal.Decimal(str(value)) == decimal.Decimal(token):
                return value
        raise ArithmeticError

    try:
        decoded = json.loads(raw, parse_float=number, parse_int=number)
    except ArithmeticError:
        return {"$variant": raw}
    if decoded is None or (isinstance(decoded, dict) and decoded.keys() == {"$variant"}):
        return {"$variant": decoded}
    return decoded


# Encode nested values using the documented suite format.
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
        return variant_cell(v.toJson())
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


def golden_result(spark, frame):
    # Spark's own renderer handles intervals, nested types and years outside
    # Python's datetime range. Binary text, in contrast, can lose bytes.
    names = {"tinyint": "byte", "smallint": "short", "int": "integer", "bigint": "long"}
    schema = []
    for field in frame._jdf.schema().fields():
        typ = field.dataType().simpleString()
        schema.append({"name": field.name(), "type": names.get(typ, typ)})
    types = {column["type"] for column in schema}
    # The text renderer also prints both the keyword "NULL" and SQL null
    # as NULL. Collect ordinary string columns as native values.
    plain = {"boolean", "byte", "short", "integer", "long", "string", "void"}
    native_strings = "string" in types and all(t in plain or t.startswith("decimal(") for t in types)
    if types.intersection({"binary", "array<timestamp>"}) or native_strings:
        rows = list(text_rows(frame, schema))
    else:
        plan = frame._jdf.queryExecution().executedPlan()
        data = spark._jvm.org.apache.spark.sql.execution.HiveResult.hiveResultString(plan)
        rows = []
        for i in range(data.size()):
            cells = data.apply(i).split("\t")
            if len(cells) != len(schema):
                raise ValueError("ambiguous column boundaries in Spark golden result")
            for j, cell in enumerate(cells):
                if cell == "NULL":
                    cells[j] = None
                elif schema[j]["type"] == "timestamp" and "." in cell:
                    whole, fraction = cell.rsplit(".", 1)
                    cells[j] = whole + "." + fraction.ljust(6, "0")
            rows.append(cells)
    return {"schema": schema, "rows": rows}


def sql_condition(spark, cause):
    # A failed task can wrap the real SQL exception in an unclassified
    # SparkException. Keep the first structured condition in the cause chain.
    throwable = spark._jvm.java.lang.Class.forName("org.apache.spark.SparkThrowable")
    while cause is not None:
        if throwable.isInstance(cause) and (condition := cause.getCondition()):
            return condition
        if cause.getClass().getName() == "java.lang.ArithmeticException":
            return "java.lang.ArithmeticException"
        cause = cause.getCause()
    return None


def spark_fault(cause):
    # Some older runtimes throw raw JVM exceptions on newer SQL tests.
    # A bridge or conversion failure must still abort the adapter.
    while cause is not None:
        if cause.getClass().getName() in {
            "java.lang.ClassCastException", "java.lang.IndexOutOfBoundsException",
            "java.lang.ArrayIndexOutOfBoundsException",
        }:
            for frame in cause.getStackTrace():
                if frame.getClassName().startswith("org.apache.spark.sql."):
                    return f"{cause} at {frame}"
        cause = cause.getCause()
    return None


def evaluate(spark, sql, documented, apache=False):
    start = time.time_ns() // 1000
    types = None
    try:
        frame = spark.sql(sql)
        if apache:
            return {"result": golden_result(spark, frame)}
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
        condition = exc.getCondition()
        if not condition and apache and getattr(exc, "_origin", None) is not None:
            condition = sql_condition(spark, exc._origin)
        failure = {"error": condition or str(exc)}
        if types is not None:
            failure["types"] = types
        return failure
    except Py4JJavaError as exc:
        if apache and (condition := sql_condition(spark, exc.java_exception)):
            return {"error": condition}
        if fault := spark_fault(exc.java_exception):
            return {"engine_error": fault}
        raise


def execute(spark, request):
    previous = None
    documented = request.get("suite") == "documented"
    apache = request.get("suite") in ("apache", "regressions")
    session = spark
    for case in request["cases"]:
        mode, views = case["ansi"], case.get("views", [])
        if previous != (mode, views):
            previous = mode, views
            session = spark.newSession() if apache else spark
            session.conf.set("spark.sql.ansi.enabled", str(mode).lower())
            for name, sql in request["tables"].items():
                session.sql(sql).createOrReplaceTempView(name)
            for view in views:
                session.sql(view["sql"]).createOrReplaceTempView(view["name"])
        yield {"id": case["id"], "ansi": mode, **evaluate(session, case["sql"], documented, apache)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runtime", help="Check this Spark runtime against the requested reference")
    args = parser.parse_args()
    request = json.load(sys.stdin)
    # Python converts collected timestamps using the process time zone.
    os.environ["TZ"] = request["timezone"]
    if hasattr(time, "tzset"):
        time.tzset()
    apache = request.get("suite") in ("apache", "regressions")
    builder = (
        SparkSession.builder.master("local[2]" if apache else "local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "4" if apache else "1")
        .config("spark.sql.session.timeZone", request["timezone"])
    )
    if request["spark_version"] == "4.3.0":
        # Match the test harness that produced the plan-validation error in
        # group-analytics.sql. Normal Spark sessions skip this validation.
        builder.config("spark.sql.planChangeValidation", "true")
    if apache:
        # Match SQLQueryTestSuite and SharedSparkSession. Evaluating VALUES
        # early changes seeded random sequences and aggregate rounding.
        builder.config("spark.sql.datetime.java8API.enabled", "true")
        builder.config("spark.sql.timeType.enabled", "true")
        builder.config("spark.sql.optimizer.excludedRules",
                       "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation")
    spark = builder.getOrCreate()
    try:
        version = request["spark_version"] if args.runtime is None else args.runtime
        if pyspark.__version__ != version or spark.version != version:
            raise RuntimeError(
                f"Expected {version}, got PySpark {pyspark.__version__} and Spark {spark.version}"
            )
        if request.get("suite") in ("documented", "apache", "regressions"):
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
