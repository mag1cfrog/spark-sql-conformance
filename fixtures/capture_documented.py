"""Capture both ANSI modes of the documented SQL examples with PySpark."""

import argparse
import json
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
ADAPTER = HERE.parent / "adapters" / "run_pyspark.py"


def request_for(queries, version="4.2.0"):
    seen = set()
    for q in queries:
        if set(q) != {"id", "sql"} or not all(isinstance(v, str) and v.strip() for v in q.values()):
            raise ValueError(f"Expected a nonempty id and SQL string, got {q!r}")
        if q["id"] in seen:
            raise ValueError(f"Duplicate example: {q['id']}")
        seen.add(q["id"])
    if not seen:
        raise ValueError("No documented examples")
    return {
        "suite": "documented", "spark_version": version, "timezone": "UTC", "tables": {},
        "cases": [
            {"id": q["id"], "ansi": ansi, "sql": q["sql"]}
            for ansi in (False, True) for q in queries
        ],
    }


def fixture(request, payload):
    # Preserve the snapshot's key order for nested Spark JSON types.
    observations = json.loads(payload, object_hook=lambda obj: dict(sorted(obj.items())))
    header = {k: request[k] for k in ("spark_version", "timezone", "tables")}
    lines = []
    for case, obs in zip(request["cases"], observations, strict=True):
        if obs["id"] != case["id"] or obs["ansi"] is not case["ansi"]:
            raise ValueError(f"Unexpected observation for {case['id']} (ANSI {case['ansi']})")
        if ("error" in obs) == ("result" in obs):
            raise ValueError(f"Expected one result or error for {case['id']}")
        if "result" in obs:
            result = obs["result"]
            answer = {"result": {"types": result["types"], "rows": result["rows"]}}
        else:
            answer = {k: obs[k] for k in ("error", "types") if k in obs}
        lines.append(json.dumps({**case, **answer}, allow_nan=False, separators=(",", ":")))
    prefix = json.dumps(header, separators=(",", ":"))[:-1]
    return prefix + ',"cases":[\n' + ",\n".join(lines) + "\n]}\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="Where to write the candidate fixture")
    args = parser.parse_args()
    queries = json.loads((HERE / "documented-queries.json").read_text(encoding="utf-8"))
    request = request_for(queries)
    result = subprocess.run(
        ["uv", "run", "--script", str(ADAPTER)],
        input=json.dumps(request).encode(), stdout=subprocess.PIPE, check=True,
    )
    data = fixture(request, result.stdout)
    args.output.write_text(data, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
