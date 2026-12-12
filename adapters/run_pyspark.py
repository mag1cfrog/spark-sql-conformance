# /// script
# requires-python = ">=3.10"
# dependencies = ["pyspark==4.2.0"]
# ///
"""From conformance/, run `cargo run --locked -- uv run --script adapters/run_pyspark.py`."""

import json
import sys

import pyspark
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession


def execute(spark, request):
    mode = None
    for case in request["cases"]:
        if mode != case["ansi"]:
            mode = case["ansi"]
            spark.conf.set("spark.sql.ansi.enabled", str(mode).lower())
            for name, sql in request["tables"].items():
                spark.sql(sql).createOrReplaceTempView(name)

        observation = {"id": case["id"], "ansi": mode}
        try:
            frame = spark.sql(case["sql"])
            observation["result"] = {
                "schema": [
                    {"name": field.name, "type": field.dataType.jsonValue()}
                    for field in frame.schema
                ],
                "rows": [
                    [None if cell is None else str(cell) for cell in row]
                    for row in frame.collect()
                ],
            }
        except PySparkException as exc:
            observation["error"] = exc.getCondition() or str(exc)
        yield observation


def main():
    request = json.load(sys.stdin)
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
        observations = list(execute(spark, request))
    finally:
        spark.stop()
    json.dump(observations, sys.stdout)


if __name__ == "__main__":
    main()
