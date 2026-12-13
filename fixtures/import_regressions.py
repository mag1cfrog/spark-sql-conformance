"""Import read-only SQL regressions and capture fresh answers with PySpark.

Pass the tests/fixtures directory from a trusted Delta Arrow Reader checkout.
Inspect the SQL before running it. The capture executes it locally.
"""

import argparse
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
REFERENCE = HERE / "references" / "4.2.0"
TOPICS = {
    "2934": "grouping-casts",
    "2955": "nested-intervals",
    "2962": "map-lookup",
    "3024": "decimal-rounding",
    "3029": "correlated-aggregates",
    "3134": "bit-xor-window",
    "3200": "date-range",
}


def inputs(root):
    """Yield each source query once per ANSI setting, with its ordering rule."""
    for folder in ("function-resolution", "sail-regressions"):
        files = sorted((root / folder).glob("*.sql.json"))
        if not files:
            raise ValueError(f"No SQL files in {folder}")
        for path in files:
            group = path.name.removesuffix(".sql.json")
            topic = TOPICS.get(group, group)
            source = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(source, dict):
                source = [{"id": k, "sql": v, "ordered": True} for k, v in source.items()]
            queries = {q["id"]: q for q in source}
            if not queries or len(queries) != len(source):
                raise ValueError(f"Empty or duplicate inputs in {path}")
            ref = json.loads(path.with_name(group + ".spark.json").read_text(encoding="utf-8"))
            if (ref["spark_version"], ref["timezone"]) != ("4.2.0", "UTC"):
                raise ValueError(f"Unexpected reference session for {group}")
            pending = {(k, ansi) for k in queries for ansi in (False, True)}
            for r in ref["cases"]:
                key = r["id"], r["ansi"]
                if type(r["ansi"]) is not bool or key not in pending:
                    raise ValueError(f"Unknown or duplicate case in {group}: {key}")
                pending.remove(key)
                q = queries[r["id"]]
                case = {"id": f"regression.{topic}/{q['id']}", "ansi": r["ansi"], "sql": q["sql"]}
                if not q["ordered"]:
                    case["unordered"] = True
                yield case, r.get("condition", r.get("execution_error"))
            if pending:
                raise ValueError(f"Missing reference cases for {group}: {sorted(pending)}")


def selection(root):
    seen = set()
    for name in ("registered-queries", "documented", "apache"):
        fixture = json.loads((REFERENCE / f"{name}.json").read_text(encoding="utf-8"))
        if not fixture["tables"]:
            seen.update((q["sql"], q["ansi"]) for q in fixture["cases"] if not q.get("views"))
    expected = {}
    cases = []
    for case, condition in inputs(root):
        query = case["sql"], case["ansi"]
        if query in seen:
            continue
        seen.add(query)
        key = case["id"], case["ansi"]
        if key in expected:
            raise ValueError(f"Duplicate case {key}")
        cases.append(case)
        expected[key] = condition
    return sorted(cases, key=lambda q: q["ansi"]), expected


def render(cases, expected, replies):
    lines = []
    for case, reply in zip(cases, replies, strict=True):
        key = case["id"], case["ansi"]
        if (reply["id"], reply["ansi"]) != key or reply.get("error") != expected[key]:
            raise ValueError(f"Unexpected Spark observation for {key}: {reply}")
        field = "error" if expected[key] is not None else "result"
        entry = {**case, field: reply[field]}
        lines.append(json.dumps(entry, separators=(",", ":"), allow_nan=False))
    return ('{"spark_version":"4.2.0","timezone":"UTC","tables":{},"cases":[\n'
            + ",\n".join(lines) + "\n]}\n")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("fixtures", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    cases, expected = selection(args.fixtures)
    request = {"suite": "regressions", "spark_version": "4.2.0", "timezone": "UTC",
               "tables": {}, "cases": [{k: c[k] for k in ("id", "ansi", "sql")} for c in cases]}
    adapter = HERE.parent / "adapters" / "run_pyspark.py"
    proc = subprocess.run(["uv", "run", "--script", str(adapter)],
                          input=json.dumps(request).encode(), stdout=subprocess.PIPE, check=True)
    data = render(cases, expected, json.loads(proc.stdout))
    args.output.write_text(data, encoding="utf-8", newline="\n")
    print(f"Captured {len(cases)} cases in {args.output}", file=sys.stderr)


if __name__ == "__main__":
    main()
