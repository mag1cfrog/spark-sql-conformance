"""Build and compare Spark SQL references without replacing the bundled answers."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from datetime import time

import apache_inventory as inventory
import import_apache
from capture_documented import ADAPTER, HERE, fixture, request_for
from capture_registered_queries import ACTIVE, CUSTOMERS, QUERIES
from reference_diff import compare_references, summary

ROOT = HERE.parent
REFERENCES = HERE / "references"
TARGET = ROOT / "target"
SQL_TESTS = "sql/core/src/test/resources/sql-tests"
REVISIONS = {
    "4.2.0": "32f7299601108917fb01920a54e084595b7b3bf8",
    "4.3.0": "98bc0212c94705434471627068f41e374ccab143",
}
PYARROW = "26.0.1"
SUITES = {"registered": "registered-queries", "documented": "documented",
          "regressions": "regressions", "apache": "apache"}
FILES = [f"{name}.json" for name in SUITES.values()] + [
    "apache-files.txt", "apache-inventory.json", "arrow-inputs.json",
]


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def version_number(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", value):
        raise ValueError(f"expected an exact Spark release, got {value!r}")
    return value


def spark_sources(version, checkout):
    """Use a local checkout or cache a sparse copy of the exact upstream tag."""
    tag = f"v{version_number(version)}"
    if checkout is None:
        checkout = TARGET / "spark-src" / version
        if not checkout.exists():
            checkout.parent.mkdir(parents=True, exist_ok=True)
            with TemporaryDirectory(dir=checkout.parent) as tmp:
                clone = Path(tmp) / "spark"
                subprocess.run(["git", "clone", "--depth=1", "--filter=blob:none", "--sparse",
                                "--branch", tag, "https://github.com/apache/spark.git", clone], check=True)
                subprocess.run(["git", "-C", clone, "sparse-checkout", "set", SQL_TESTS], check=True)
                clone.rename(checkout)

    def git(*args):
        return subprocess.check_output(["git", "-C", checkout, *args], text=True).strip()

    revision = git("rev-parse", "HEAD")
    expected = REVISIONS.get(version) or git("rev-parse", f"refs/tags/{tag}^{{commit}}")
    if revision != expected or git("status", "--porcelain", "--untracked-files=all", "--", SQL_TESTS):
        raise ValueError(f"expected clean Spark {version} SQL tests at {expected}")
    # A clean sparse checkout can omit both a query and its expected output.
    tracked = git("ls-tree", "-rz", "--name-only", revision, "--",
                  f"{SQL_TESTS}/inputs", f"{SQL_TESTS}/results")
    for name in tracked.split("\0"):
        if name and not (checkout / name).is_file():
            raise ValueError(f"incomplete Spark {version} checkout: missing {name}")
    return checkout / SQL_TESTS, revision


def golden_files(version, root):
    snapshot = inventory.scan(root, version)
    inventory.validate_snapshot(snapshot)
    files = [name for name, row in snapshot["files"].items() if row["group"] in import_apache.IN_SCOPE]
    # Published reports fingerprint the selection in order. Append newly
    # eligible files without renumbering earlier cases or sorting the baseline.
    selection = REFERENCES / version / "apache-files.txt"
    previous = selection.read_text(encoding="utf-8").splitlines() if selection.exists() else []
    if len(previous) != len(set(previous)) or not set(previous) <= set(files):
        raise ValueError(f"previous Spark {version} selection has duplicates or lost coverage")
    names = [*previous, *(p for p in files if p not in previous)]
    stems = [name.removesuffix(".sql") for name in names]
    data = import_apache.export(root, stems, snapshot["files"], version)
    stats = inventory.report(snapshot, json.loads(data), stems)
    if stats["counts"]["pending"]["queries"]:
        raise ValueError("incomplete Apache selection")
    return {"apache-files.txt": "".join(f"{n}\n" for n in names),
            "apache-inventory.json": inventory.render(snapshot), "apache.json": data}


def inputs(name, version):
    if name == "registered":
        queries = [{"id": k, "sql": " ".join(s.split())} for k, s in QUERIES.items()]
    elif name == "regressions":
        queries = load(HERE / "regression-queries.json")
    else:
        queries = load(HERE / "documented-queries.json")
    unordered = set()
    if name == "regressions":
        for q in queries:
            if "unordered" in q:
                if q.pop("unordered") is not True:
                    raise ValueError("invalid regression ordering rule")
                unordered.add(q["id"])
    request = request_for(queries, version)
    request["suite"] = name
    if name == "registered":
        request["tables"] = {"customers": CUSTOMERS.strip(), "active": ACTIVE.strip()}
    return request, unordered


def python(version):
    return ["uv", "run", "--no-project", "--python", "3.12", "--with",
            f"pyspark=={version_number(version)}", "--with", f"pyarrow=={PYARROW}", "python", "-B"]


def capture_rows(request, unordered, payload):
    name = request["suite"]
    if name == "documented":
        return fixture(request, payload)
    header = {k: request[k] for k in ("spark_version", "timezone", "tables")}
    rows = []
    for q, reply in zip(request["cases"], json.loads(payload), strict=True):
        if (reply["id"] != q["id"] or reply["ansi"] is not q["ansi"]
                or ("result" in reply) == ("error" in reply)):
            raise ValueError(f"unexpected Spark response for {q['id']}")
        if name == "registered":
            result = reply["result"]
            rows.append({**q, "schema": result["schema"], "rows": result["rows"]})
        else:
            order = {"unordered": True} if q["id"] in unordered else {}
            answer = "error" if "error" in reply else "result"
            rows.append({**q, **order, answer: reply[answer]})
    if name == "registered":
        return json.dumps(dict(header, cases=rows), indent=2, allow_nan=False) + "\n"
    lines = [json.dumps(c, separators=(",", ":"), allow_nan=False) for c in rows]
    return json.dumps(header, separators=(",", ":"))[:-1] + ',"cases":[\n' + ",\n".join(lines) + "\n]}\n"


def digests(directory):
    return {f: hashlib.sha256((directory / f).read_bytes()).hexdigest() for f in FILES}


def build(directory, version, checkout):
    root, revision = spark_sources(version, checkout)
    for filename, data in golden_files(version, root).items():
        (directory / filename).write_text(data, encoding="utf-8", newline="\n")
    for name in ("registered", "regressions", "documented"):
        request, unordered = inputs(name, version)
        print(f"Recording {len(request['cases'])} {name} cases on Spark {version}", flush=True)
        payload = subprocess.check_output([*python(version), ADAPTER], input=json.dumps(request).encode())
        if name == "documented":
            payload = keep_clock_samples(request, payload, REFERENCES / version / "documented.json")
        data = capture_rows(request, unordered, payload)
        (directory / f"{SUITES[name]}.json").write_text(data, encoding="utf-8", newline="\n")
    subprocess.run([*python(version), HERE / "capture_arrow_inputs.py", "--directory", directory], check=True)
    manifest = {"spark_version": version, "spark_revision": revision, "pyarrow": PYARROW,
                "sha256": digests(directory)}
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")


def capture(version, checkout, destination):
    version_number(version)
    destination = destination or TARGET / "references" / version
    if destination.resolve().is_relative_to(REFERENCES.resolve()):
        raise ValueError("use a candidate directory outside fixtures/references")
    if destination.exists() or destination.is_symlink():
        raise ValueError(f"{destination} already exists, choose a new --out directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as tmp:
        candidate = Path(tmp) / "candidate"
        candidate.mkdir()
        build(candidate, version, checkout)
        if destination.exists() or destination.is_symlink():
            raise ValueError(f"{destination} already exists")
        candidate.rename(destination)
    print(f"Candidate written to {destination}")


CLOCK_IDS = {"scalar.datetime.unix_timestamp/01", *(
    f"scalar.datetime.current_time/{i:02d}" for i in range(1, 6)
)}


def keep_clock_samples(request, payload, previous):
    # The Rust checker verifies live clock values against their execution
    # windows. A fresh wall-clock sample alone must not change a baseline.
    cases = load(previous)["cases"] if previous.exists() else []
    old = {(c["id"], c["ansi"], c["sql"]): c["result"] for c in cases
           if c["id"] in CLOCK_IDS and "result" in c}
    observations = json.loads(payload)
    for q, reply in zip(request["cases"], observations, strict=True):
        prior = old.get((q["id"], q["ansi"], q["sql"]))
        result = reply.get("result")
        if q["id"] in CLOCK_IDS and result:
            if not valid_clock(result, reply.get("window_us")):
                raise ValueError(f"invalid clock sample for {q['id']}")
            if prior and result["types"] == prior["types"]:
                result["rows"] = prior["rows"]
    return json.dumps(observations, allow_nan=False)


def valid_clock(result, window):
    if (not window or len(window) != 2 or not all(type(n) is int and n >= 0 for n in window)
            or window[0] > window[1]):
        return False
    start, end = window
    (typ,) = result["types"]
    ((value,),) = result["rows"]
    if typ == "long":
        return type(value) is int and start // 1_000_000 <= value <= end // 1_000_000
    precision = re.fullmatch(r"time\(([0-6])\)", typ)
    if (not precision or not isinstance(value, str)
            or not re.fullmatch(r"[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?", value)):
        return False
    t = time.fromisoformat(value)
    tick = 10 ** (6 - int(precision[1]))
    micros = ((t.hour * 60 + t.minute) * 60 + t.second) * 1_000_000 + t.microsecond
    first = start // tick * tick
    return (t.tzinfo is None and micros % tick == 0
            and (micros - first) % 86_400_000_000 <= end - first)


def read_reference(value):
    """A version always denotes bundled data. A path denotes a candidate."""
    bundled = re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", value)
    directory = REFERENCES / value if bundled else Path(value).resolve()
    manifest_path = directory / "manifest.json"
    manifest = load(manifest_path)
    if manifest["sha256"] != digests(directory):
        raise ValueError(f"reference hashes differ from {manifest_path}")
    suites = {k: load(directory / f"{v}.json") for k, v in SUITES.items()}
    version = version_number(suites["registered"]["spark_version"])
    if (bundled and value != version) or manifest["spark_version"] != version:
        raise ValueError(f"version mismatch in {directory}")
    for name, suite in suites.items():
        if suite["spark_version"] != version or suite["timezone"] != "UTC" or not suite["cases"]:
            raise ValueError(f"missing cases or different Spark session in {name}")
        seen = set()
        for case in suite["cases"]:
            key = case["id"], case["ansi"]
            if key in seen or type(case["ansi"]) is not bool or not case["sql"].strip():
                raise ValueError(f"invalid or duplicate {name} case {key}")
            seen.add(key)
    return directory, version, suites, manifest


def verify(value, checkout):
    directory, version, suites, manifest = read_reference(value)
    root, revision = spark_sources(version, checkout)
    if manifest["spark_revision"] != revision or manifest["pyarrow"] != PYARROW:
        raise ValueError("reference uses a different Spark revision or PyArrow version")
    for name, data in golden_files(version, root).items():
        if (directory / name).read_bytes() != data.encode("utf-8"):
            raise ValueError(f"{name} differs from Spark {version} or the selected scope")
    for name in ("registered", "documented", "regressions"):
        request, unordered = inputs(name, version)
        suite = suites[name]
        if suite["tables"] != request["tables"]:
            raise ValueError(f"unexpected {name} input tables")
        for case, q in zip(suite["cases"], request["cases"], strict=True):
            if (any(q[k] != case[k] for k in q) or case.get("views")
                    or case.get("unordered", False) is not (q["id"] in unordered)):
                raise ValueError(f"unexpected {name} query or ordering at {q['id']}")
    subprocess.run([*python(version), HERE / "capture_arrow_inputs.py", "--directory", directory, "--check"],
                   stdout=sys.stderr, check=True)
    # Exercise the public CLI for every bundled release. Only unbundled
    # candidates need the example that loads an arbitrary directory.
    if directory == REFERENCES / version:
        args = ["--", "reference", "--spark-version", version, "--profile", "full", "--format", "json"]
    else:
        args = ["--example", "verify_reference", "--", directory, *python(version), ADAPTER]
    subprocess.run(["cargo", "run", "--quiet", "--locked", *args], cwd=ROOT,
                   env={**os.environ, "UV_PYTHON": "3.12"}, check=True)


def file_changes(old, new):
    left, right = [set((p / "apache-files.txt").read_text(encoding="utf-8").splitlines())
                   for p in (old, new)]
    def reasons(names, other):
        files = load(other / "apache-inventory.json")["files"]
        return {n: files[n]["group"] if n in files else "absent" for n in sorted(names)}
    return {"added": reasons(right - left, old), "removed": reasons(left - right, new)}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    record = commands.add_parser("capture", help="record a candidate outside the published fixtures")
    record.add_argument("version", help="exact Spark release, e.g. 4.3.0")
    record.add_argument("--out", type=Path, help="new output directory, default target/references/VERSION")
    check = commands.add_parser("verify", help="check sources, Arrow inputs and every case with PySpark")
    check.add_argument("reference", help="bundled version or path to a candidate directory")
    for cmd in (record, check):
        cmd.add_argument("--spark-src", type=Path, help="local Spark Git checkout instead of fetching the tag")
    compare = commands.add_parser("diff", help="compare two bundled versions or candidate directories")
    compare.add_argument("before")
    compare.add_argument("after")
    compare.add_argument("--format", choices=["text", "json"], default="text")
    args = cli.parse_args()
    os.environ.update(TZ="UTC", SPARK_LOCAL_IP="127.0.0.1")
    try:
        if args.command == "capture":
            capture(args.version, args.spark_src, args.out)
        elif args.command == "verify":
            verify(args.reference, args.spark_src)
        else:
            old_dir, old, before, _ = read_reference(args.before)
            new_dir, new, after, _ = read_reference(args.after)
            report = compare_references(old, before, new, after, CLOCK_IDS)
            report["apache_files"] = file_changes(old_dir, new_dir)
            print(json.dumps(report, indent=2) if args.format == "json" else summary(report))
    except subprocess.CalledProcessError as exc:
        cli.exit(1, f"{args.command}: {exc.cmd[0]} exited with status {exc.returncode}\n")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        cli.error(str(exc))


if __name__ == "__main__":
    main()
