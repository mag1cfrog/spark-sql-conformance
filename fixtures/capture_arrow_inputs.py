# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["pyspark==4.2.0", "pyarrow==26.0.1"]
# ///
"""Rebuild the Arrow IPC streams for input views only. Run with uv run --script fixtures/capture_arrow_inputs.py."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import TimeType, YearMonthIntervalType


FIXTURES = Path(__file__).resolve().parent / "references" / "4.2.0"


def inputs(directory):
    for name in ("registered-queries", "documented", "apache", "regressions"):
        suite = json.loads((directory / f"{name}.json").read_text(encoding="utf-8"))
        tables = sorted(suite["tables"].items())
        for case in suite["cases"]:
            views = tables + [(v["name"], v["sql"]) for v in case.get("views", [])]
            if views:
                yield suite["spark_version"], suite["timezone"], case["ansi"], tuple(views)


def arrow_table(frame):
    # PySpark's Arrow bridge cannot export year-month intervals directly.
    # Carry whole months without assuming a fixed number of days per month.
    months = [i for i, field in enumerate(frame.schema)
              if isinstance(field.dataType, YearMonthIntervalType)]
    if not months:
        return frame.toArrow()
    columns = [frame[name] for name in frame.columns]
    for i in months:
        col = columns[i].cast("interval year to month")
        columns[i] = (F.extract(F.lit("YEAR"), col) * 12
                      + F.extract(F.lit("MONTH"), col)).alias(frame.columns[i])
    table = frame.select(*columns).toArrow()
    for i in months:
        values = [None if m is None else (m, 0, 0) for m in table.column(i).to_pylist()]
        typ = pa.month_day_nano_interval()
        field = table.field(i).with_type(typ)
        table = table.set_column(i, field, pa.array(values, type=typ))
    return table


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="compare against the bundled streams")
    parser.add_argument("--directory", type=Path, default=FIXTURES, help="reference directory")
    args = parser.parse_args()
    output = args.directory / "arrow-inputs.json"
    os.environ["TZ"] = "UTC"
    groups = {}
    spark = (SparkSession.builder.master("local[2]")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.timeType.enabled", "true")
             .getOrCreate())
    try:
        for version, timezone, ansi, views in sorted(set(inputs(args.directory))):
            if spark.version != version:
                raise ValueError(f"expected Spark {version}, found {spark.version}")
            session = spark.newSession()
            session.conf.set("spark.sql.session.timeZone", timezone)
            session.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            # Match the Rust key, including earlier views a later view can use.
            key = json.dumps([version, timezone, ansi, views], ensure_ascii=False, separators=(",", ":"))
            digest = hashlib.sha256(key.encode()).hexdigest()
            tables = groups[digest] = []
            for name, sql in views:
                frame = session.sql(sql)
                frame.createOrReplaceTempView(name)
                table = arrow_table(frame)
                # Empty inputs need an explicit schema. Arrow storage alone
                # loses TIME precision and year-month interval qualifiers.
                if not table.num_rows or any(
                    isinstance(f.dataType, (TimeType, YearMonthIntervalType)) for f in frame.schema
                ):
                    metadata = dict(table.schema.metadata or {})
                    metadata[b"spark_schema"] = frame.schema.json().encode()
                    table = table.replace_schema_metadata(metadata)
                sink = pa.BufferOutputStream()
                with pa.ipc.new_stream(sink, table.schema) as stream:
                    stream.write_table(table)
                encoded = base64.b64encode(sink.getvalue()).decode("ascii")
                tables.append({"name": name, "ipc_base64": encoded})
    finally:
        spark.stop()

    data = (json.dumps(groups, indent=2, sort_keys=True) + "\n").encode()
    if args.check:
        if output.read_bytes() != data:
            raise SystemExit(f"Arrow inputs differ. Rebuild and review {output}.")
    else:
        output.write_bytes(data)
    print(f"{len(groups)} input groups, {sum(map(len, groups.values()))} tables")


if __name__ == "__main__":
    main()
