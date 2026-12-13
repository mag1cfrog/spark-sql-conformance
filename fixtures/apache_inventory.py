"""Check read-only query coverage against a reviewed Spark SQLQueryTestSuite snapshot."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys

from import_apache import FILES, IN_SCOPE, MANIFEST, READ_ONLY_PREFIX, TARGET, export, source_digest

VERSION = "4.2.0"
SOURCE = "https://github.com/apache/spark/tree/v{}/sql/core/src/test/resources/sql-tests"
# Number of paired files, golden blocks and Java 21 variants.
SIZES = {"4.2.0": (349, 19284, 7), "4.3.0": (367, 20791, 7)}
REASONS = {
    "standalone": "Independent read-only statements",
    "static_inputs": "Read-only statements over file-local sample views",
    "shared_tables": "Needs tables supplied by Spark's test harness",
    "postgresql": "Needs Spark's PostgreSQL test functions or legacy interval settings",
    "functions": "Needs test-only UDF, UDAF or UDTF registration",
    "import": "Imports SQL from another test script",
    "configuration": "Requires a session setting or a configuration matrix",
    "time_zone": "Golden timestamps depend on a non-UTC session",
    "view_changes": "Redefines a view during the script",
    "commands": "Includes SQL commands beyond read-only queries and local sample views",
}

# Reviewed dependencies not evident from the statement verb. Keep these
# independent of the importer's current limits and of any engine's pass rate.
DEPENDENCIES = {
    "comments.sql": "shared_tables",
    "limit.sql": "shared_tables",
    "operators.sql": "shared_tables",
    "subquery/subquery-in-from.sql": "shared_tables",
    "datetime-formatting.sql": "time_zone",
    "try_datetime_functions.sql": "time_zone",
    "timestamp.sql": "time_zone",
}
BLOCK = re.compile(
    r"^-- !query\n(.*?)\n-- !query schema\n(.*?)\n-- !query output\n(.*?)(?=\n\n\n-- !query\n|\n?\Z)",
    re.M | re.S,
)
VIEW = re.compile(
    r"create\s+(?:or\s+replace\s+)?temp(?:orary)?\s+view\s+(\w+)\s*"
    r"(?:\([^()]*\)\s*)?as\s*\(?\s*(?:select|with|values)\b", re.I,
)
DROP = re.compile(r"drop\s+view\s+(?:if\s+exists\s+)?(\w+)\s*$", re.I)


def classify(path, source, queries):
    """Identify one primary boundary per complete file. Never execute these statements."""
    if path in DEPENDENCIES:
        return DEPENDENCIES[path], []
    if path.startswith(("udf/", "udaf/", "udtf/")):
        return "functions", []
    if path.startswith("postgreSQL/"):
        return "postgresql", []
    if re.search(r"(?m)^\s*--IMPORT\b", source):
        return "import", []
    # The 4.2.0 files marked --ONLY_IF spark target our reference engine.
    if (path.startswith(("nonansi/", "timestampNTZ/"))
            or any(target != "spark" for target in re.findall(r"(?m)^\s*--ONLY_IF\s+(\S+)", source))
            or re.search(r"(?m)^\s*--(?:SET|CONFIG_DIM\d+)\b", source)
            or any(re.match(r"(?:set|reset)\b", q, re.I) for q in queries)):
        return "configuration", []

    # A setup or cleanup statement occupies a numbered block, but is not a
    # scored query. Views can depend on other static views from the same file.
    views = {}
    for query in queries:
        if match := VIEW.match(query):
            name = match[1].lower()
            if name in views and views[name] != query:
                return "view_changes", []
            views[name] = query
    setup = []
    for number, query in enumerate(queries, 1):
        if re.match(r"(?:select|with|values)\b", query, re.I):
            continue
        drop = DROP.fullmatch(query)
        if VIEW.match(query) or (drop and drop[1].lower() in views):
            setup.append(number)
        else:
            return "commands", []
    if len(setup) == len(queries):
        return "commands", []
    return ("static_inputs" if setup else "standalone"), setup


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def inspect_file(name, source, golden):
    blocks = BLOCK.findall(golden)
    markers = [len(re.findall(f"^{marker}$", golden, re.M))
               for marker in ("-- !query", "-- !query schema", "-- !query output")]
    if not blocks or markers != [len(blocks)] * 3:
        raise ValueError(f"malformed golden blocks in {name}")
    sha = source_digest(source, golden)
    limit = READ_ONLY_PREFIX.get((name, sha), len(blocks))
    group, setup = classify(name, source, [q for q, _, _ in blocks[:limit]])
    row = {"group": group, "blocks": len(blocks), "sha256": sha}
    if limit < len(blocks):
        row["read_only_blocks"] = limit
    if group not in IN_SCOPE:
        return row

    if setup:
        row["setup"] = setup
    row["expected_errors"] = 0
    for number, (_, schema, output) in enumerate(blocks[:limit], 1):
        if number in setup:
            if schema != "struct<>" or output:
                raise ValueError(f"unexpected setup result at {name}#{number}")
        elif schema == "struct<>":
            # Plain JVM exceptions still need a comparison policy. Keep them
            # in the target instead of silently dropping difficult cases.
            if not output:
                raise ValueError(f"unclassified empty schema at {name}#{number}")
            row["expected_errors"] += 1
            if not re.search(r'"errorClass"\s*:\s*"[^"]+"', output):
                row.setdefault("without_condition", []).append(number)
    return row


def scan(root, version=VERSION):
    inputs = root / "inputs"
    results = root / "results"
    paths = {p.relative_to(inputs).as_posix() for p in inputs.rglob("*.sql")}
    goldens = {p.relative_to(results).as_posix() for p in results.rglob("*.sql.out*")}
    defaults = {p.removesuffix(".out") for p in goldens if p.endswith(".sql.out")}
    if not defaults or defaults - paths or paths - defaults != {"ignored.sql"}:
        raise ValueError("expected paired SQL inputs and default goldens except ignored.sql")
    extras = goldens - {p + suffix for p in defaults for suffix in (".out", ".out.java21")}
    if extras:
        raise ValueError(f"unreviewed golden variants: {sorted(extras)}")

    files = {}
    for name in sorted(defaults):
        source = (inputs / name).read_text(encoding="utf-8")
        golden = (results / (name + ".out")).read_text(encoding="utf-8")
        row = inspect_file(name, source, golden)
        variant = name + ".out.java21"
        if variant in goldens:
            row["java21_sha256"] = digest((results / variant).read_text(encoding="utf-8"))
        files[name] = row
    return {
        "spark_version": version, "source": SOURCE.format(version),
        "without_default_golden": {"ignored.sql": digest((inputs / "ignored.sql").read_text(encoding="utf-8"))},
        "files": files,
    }


def render(snapshot):
    # One record per file keeps scope and source changes easy to review.
    header = {k: v for k, v in snapshot.items() if k != "files"}
    lines = [f"    {json.dumps(path)}: {json.dumps(row)}" for path, row in snapshot["files"].items()]
    prefix = json.dumps(header, indent=2).removesuffix("\n}")
    return prefix + ',\n  "files": {\n' + ",\n".join(lines) + "\n  }\n}\n"


def validate_snapshot(snapshot):
    # Guard the release denominator even if a whole pair of input and output
    # files was accidentally omitted from the checkout used for --write.
    files = snapshot["files"]
    version = snapshot["spark_version"]
    counts = len(files), sum(f["blocks"] for f in files.values()), sum("java21_sha256" in f for f in files.values())
    if (snapshot["source"] != SOURCE.format(version) or set(snapshot["without_default_golden"]) != {"ignored.sql"}
            or not files or (version in SIZES and counts != SIZES[version])):
        raise ValueError(f"incomplete Spark {version} inventory")


def report(snapshot, fixture, imported=FILES):
    version = snapshot["spark_version"]
    if fixture["spark_version"] != version:
        raise ValueError("Spark version mismatch")
    if fixture["timezone"] != "UTC":
        raise ValueError("expected the UTC session time zone")
    hashes = fixture["source_sha256"]
    if set(hashes) != set(imported) or len(hashes) != len(imported):
        raise ValueError("importer's file selection differs from apache.json")
    if not {name + ".sql" for name in hashes} <= snapshot["files"].keys():
        raise ValueError("imported file missing from inventory")
    variants = {name: snapshot["files"][name + ".sql"]["java21_sha256"] for name in hashes
                if "java21_sha256" in snapshot["files"][name + ".sql"]}
    if fixture.get("java21_sha256", {}) != variants:
        raise ValueError("Java 21 output selection differs from the inventory")
    expected_ids = set()
    errors = Counter()
    counts = {k: {"files": 0, "golden_blocks": 0} for k in ("imported", "pending", "deferred")}
    for status in ("imported", "pending"):
        counts[status].update(queries=0, expected_rows=0, expected_errors=0)
    groups = Counter()
    files = []
    for path, row in snapshot["files"].items():
        group = row["group"]
        blocks = row.get("read_only_blocks", row["blocks"])
        limit = READ_ONLY_PREFIX.get((path, row["sha256"]), row["blocks"]) if group in IN_SCOPE else row["blocks"]
        if blocks != limit or blocks > row["blocks"]:
            raise ValueError(f"unreviewed read-only boundary at {path}")
        setup = row.get("setup", [])
        if (not path.endswith(".sql") or group not in REASONS or blocks <= 0
                or not re.fullmatch("[0-9a-f]{64}", row["sha256"])
                or ("java21_sha256" in row and not re.fullmatch("[0-9a-f]{64}", row["java21_sha256"]))):
            raise ValueError(f"invalid inventory entry for {path}")
        if (bool(setup) != (group == "static_inputs") or len(setup) >= blocks
                or not set(setup) <= set(range(1, blocks + 1)) or setup != sorted(set(setup))):
            raise ValueError(f"invalid setup block numbers for {path}")
        key = path.removesuffix(".sql")
        if group in IN_SCOPE:
            plain = row.get("without_condition", [])
            if (not len(plain) <= row["expected_errors"] <= blocks - len(setup)
                    or plain != sorted(set(plain)) or any(n in setup or not 1 <= n <= blocks for n in plain)):
                raise ValueError(f"invalid error metadata for {path}")
        if key in hashes:
            if group not in IN_SCOPE or hashes[key] != row["sha256"]:
                raise ValueError(f"scope or source mismatch for imported file {path}")
            status = "imported"
            errors[path] = row["expected_errors"]
            expected_ids.update(f"{path}#{n}" for n in range(1, blocks + 1) if n not in setup)
        elif group in IN_SCOPE:
            status = "pending"
        else:
            status = "deferred"
            groups[group] += 1
        counts[status]["files"] += 1
        counts[status]["golden_blocks"] += blocks
        counts["deferred"]["golden_blocks"] += row["blocks"] - blocks
        if status != "deferred":
            total = blocks - len(setup)
            counts[status]["queries"] += total
            counts[status]["expected_rows"] += total - row["expected_errors"]
            counts[status]["expected_errors"] += row["expected_errors"]
        files.append({"path": path, "status": status, **row})

    ids = {case["id"] for case in fixture["cases"]}
    if (len(ids) != len(fixture["cases"]) or ids != expected_ids
            or any(case["ansi"] is not True or ("error" in case) == ("result" in case)
                   for case in fixture["cases"])):
        raise ValueError("apache.json must cover all and only scored blocks once in ANSI mode")
    actual_errors = Counter(case["id"].rsplit("#", 1)[0] for case in fixture["cases"] if "error" in case)
    if actual_errors != errors:
        raise ValueError("expected SQL error counts differ from the inventory")
    done = counts["imported"]["files"]
    eligible = done + counts["pending"]["files"]
    query_count = counts["imported"]["queries"] + counts["pending"]["queries"]
    if not eligible or not query_count:
        raise ValueError("empty milestone")
    return {
        "spark_version": version, "source": SOURCE.format(version),
        "default_files": len(files), "golden_blocks": sum(r["blocks"] for r in files),
        "java21_variants": sum("java21_sha256" in r for r in files),
        "without_default_golden": sorted(snapshot["without_default_golden"]),
        "eligible_queries": query_count,
        "query_progress_percent": round(100 * counts["imported"]["queries"] / query_count, 2),
        "eligible_files": eligible, "progress_percent": round(100 * done / eligible, 2),
        "counts": counts, "deferred_by_reason": dict(sorted(groups.items())),
        "reasons": REASONS, "files": files,
    }


def print_summary(data):
    print(f"Spark {data['spark_version']} / {data['default_files']} default files / {data['golden_blocks']} golden blocks")
    print(f"Additional Java 21 variants: {data['java21_variants']}  No golden: {', '.join(data['without_default_golden'])}")
    for status, row in data["counts"].items():
        queries = ""
        if "queries" in row:
            queries = (f", {row['queries']} queries "
                       f"({row['expected_rows']} results, {row['expected_errors']} errors)")
        print(f"{status.capitalize()}: {row['files']} files, {row['golden_blocks']} blocks{queries}")
    for reason, count in data["deferred_by_reason"].items():
        print(f"  {count:3}  {REASONS[reason]}")
    done = data["counts"]["imported"]["files"]
    print(f"Apache file coverage: {done}/{data['eligible_files']} ({data['progress_percent']}%)")
    print(f"Apache query coverage: {data['counts']['imported']['queries']}/{data['eligible_queries']} "
          f"({data['query_progress_percent']}%)")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group()
    source.add_argument("--check", type=Path, metavar="SQL_TESTS", help="verify the snapshot and imports against Spark sources")
    source.add_argument("--write", type=Path, metavar="SQL_TESTS", help="regenerate the snapshot for review")
    cli.add_argument("--format", choices=["text", "json"], default="text")
    cli.add_argument("--require-complete", action="store_true", help="exit 1 if eligible files remain")
    args = cli.parse_args()
    try:
        root = args.check or args.write
        fixture = TARGET.read_text(encoding="utf-8")
        if root:
            snapshot = scan(root)
            if args.check and render(snapshot) != MANIFEST.read_text(encoding="utf-8"):
                raise ValueError("Spark inventory differs from the reviewed snapshot")
            if export(root, inventory=snapshot["files"]) != fixture:
                raise ValueError("packaged cases differ from the Spark sources")
        else:
            snapshot = json.loads(MANIFEST.read_text(encoding="utf-8"))
        validate_snapshot(snapshot)
        data = report(snapshot, json.loads(fixture))
        if args.write:
            MANIFEST.write_text(render(snapshot), encoding="utf-8")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        cli.error(str(exc))
    if args.format == "json":
        print(json.dumps(data, indent=2))
    else:
        print_summary(data)
    return 1 if args.require_complete and data["counts"]["pending"]["files"] else 0


if __name__ == "__main__":
    sys.exit(main())
