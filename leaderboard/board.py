"""Build Markdown tables from complete Spark SQL Conformance JSON reports.

    python3 leaderboard/board.py --entry "My engine" 1.0 report.json

Repeat --entry with a full report for each engine and input mode. SQL and
Arrow reports go in separate tables. Use --control and --translation for
unranked comparisons. Add --apache to show only Apache golden queries.
Refresh the SQL reference from the repository root with

    spark-sql-conformance reference --format json > leaderboard/reference.json
"""

import argparse
from collections import Counter
from dataclasses import dataclass
import json
import math
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
REFERENCE = json.loads((HERE / "reference.json").read_text(encoding="utf-8"))
REFERENCE_DIR = HERE.parent / "fixtures" / "references" / REFERENCE["suites"][0]["spark_version"]
FIXTURES = {"registered": "registered-queries", "documented": "documented", "apache": "apache",
            "regressions": "regressions"}
# Pinned independently of the submitted reports. test_board exercises the
# current CLI against every Arrow input, including the Spark schema metadata.
ARROW_SHA256 = {
    "registered": "8554b2f277283b23472ea703d86a0e6713df432b3e4c37f24576b9de13396176",
    "documented": "3df4a02d7c5b95ce70c408f53c6ad32aed42b8befcd0cd6be6f77fefd40e3d6c",
    "apache": "4b7d65c6ba89e1794eacf435de5203fe779116739a6545e5cade6618cee9a9b8",
    "regressions": "4ed2b050dfc073e045164ee00a2e5dc261c747127265193a0c9e3862da98bfad",
}
OPTIONAL_COUNTS = ("input_error", "engine_error", "timeout")
KINDS = ("value_mismatch", "type_mismatch", "error_mismatch", "unsupported", "runner_error",
         *OPTIONAL_COUNTS)


def cases():
    result = {}
    for name, stem in FIXTURES.items():
        path = REFERENCE_DIR / f"{stem}.json"
        records = json.loads(path.read_text(encoding="utf-8"))["cases"]
        result[name] = {(c["id"], c["ansi"]): "error" in c for c in records}
    return result


def check_counts(report, counts):
    summary = report["summary"]
    for field in ("total", "passed", *KINDS):
        if field in OPTIONAL_COUNTS and field not in summary and not counts[field]:
            continue
        if type(summary.get(field)) is not int or summary[field] != counts[field]:
            raise ValueError(f"inconsistent {field} count")
    percent = summary["compatibility_percent"]
    rate = 100 * counts["passed"] / counts["total"]
    if type(percent) not in (int, float) or not math.isclose(percent, rate, rel_tol=0, abs_tol=1e-12):
        raise ValueError("inconsistent compatibility percentage")
    rows = report["row_comparison"]
    expected = {
        "total": counts["rows"],
        "schema_passed": counts["schema"],
        "data_passed": counts["data"],
        "column_names_only": counts["data"] - counts["schema"],
    }
    if rows != expected or any(type(v) is not int for v in rows.values()):
        raise ValueError("inconsistent row comparison")
    coverage = report["coverage"]
    if coverage != {
        "expected_rows": {"total": counts["rows"], "passed": counts["schema"]},
        "expected_sql_error": {
            "total": counts["total"] - counts["rows"],
            "passed": counts["passed"] - counts["schema"],
        },
    } or any(type(v) is not int for bucket in coverage.values() for v in bucket.values()):
        raise ValueError("inconsistent coverage")


def check_suite(suite, reference, expected, mode):
    name = suite["name"]
    digest = ARROW_SHA256[name] if mode == "arrow" else reference["suite_sha256"]
    if suite["suite_sha256"] != digest:
        raise ValueError(f"{name} does not match the pinned {mode} inputs and reference")
    for field in ("profile", "spark_version"):
        if suite[field] != reference[field]:
            raise ValueError(f"{name} has a different {field}")
    rows = len(expected) - sum(expected.values())
    counts = Counter(total=len(expected), rows=rows, passed=len(expected), schema=rows)
    if not isinstance(suite["failures"], list):
        raise ValueError(f"invalid failure list for {name}")
    seen = set()
    possible_renames = 0
    for failure in suite["failures"]:
        key = failure["id"], failure["ansi"]
        kind = failure["kind"]
        if kind not in KINDS:
            raise ValueError(f"unknown failure kind {kind} in {name}")
        if type(key[1]) is not bool or key not in expected or key in seen:
            raise ValueError(f"invalid or duplicate {name} failure for {key}")
        seen.add(key)
        counts[kind] += 1
        counts["passed"] -= 1
        if not expected[key]:
            counts["schema"] -= 1
            if name != "documented" and kind == "type_mismatch":
                possible_renames += 1

    # Only the CLI has the actual rows needed to distinguish a renamed column
    # from a type change. The JSON report preserves the count of renames.
    renamed = suite["row_comparison"]["column_names_only"]
    if type(renamed) is not int or not 0 <= renamed <= possible_renames:
        raise ValueError(f"invalid column_names_only for {name}")
    counts["data"] = counts["schema"] + renamed
    check_counts(suite, counts)
    return counts


def score(report, expected, apache=False):
    # Version 0.1 reports predate the input_mode field and always used SQL.
    mode = report.get("input_mode", "sql")
    if mode not in ("sql", "arrow"):
        raise ValueError(f"unknown input mode {mode}")
    version = report["report_version"]
    if type(version) is not int or version != 1 or report["profile"] != "full" or "error" in report:
        raise ValueError("expected a complete version 1 full report")
    suites = {s["name"]: s for s in report["suites"]}
    if suites.keys() != FIXTURES.keys() or len(report["suites"]) != len(suites):
        raise ValueError("expected each suite exactly once")
    results = {}
    total = Counter()
    for ref in REFERENCE["suites"]:
        name = ref["name"]
        results[name] = check_suite(suites[name], ref, expected[name], mode)
        total.update(results[name])
    check_counts(report, total)
    return results["apache"] if apache else total


@dataclass(frozen=True)
class Entry:
    engine: str
    version: str
    counts: Counter
    role: str = "engine"
    mode: str = "sql"


def render(entries, reference, apache=False):
    def row(rank, entry):
        c = entry.counts
        return (f"| {rank} | {entry.engine} | {entry.version} | "
                f"{c['data'] / c['rows']:.2%} | {c['schema'] / c['rows']:.2%} | "
                f"{c['passed'] / c['total']:.2%} | {c.get('input_error', 0)} | {c.get('engine_error', 0)} | "
                f"{c.get('timeout', 0)} | {c['runner_error']} |")

    scope = "Apache golden queries" if apache else "All suites"
    lines = [
        f"{scope}. Data and Schema cover {reference.counts['rows']:,} cases. "
        f"Full covers {reference.counts['total']:,}.",
        "",
        "Ranked by Data within each input mode. Errors and timeouts count as failures. "
        "Runs with runner errors are provisional and unranked.",
    ]
    for mode, label in (("sql", "SQL inputs"), ("arrow", "Arrow inputs")):
        group = [e for e in entries if e.mode == mode]
        if not group and (entries or mode == "arrow"):
            continue
        lines.extend([
            "", f"## {label}", "",
            "| Rank | Engine | Version | Data | Schema | Full | Input errors | Engine errors | Timeouts | Runner errors |",
            "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        ])
        if mode == "sql":
            lines.append(row("Ref", reference))
        previous = None
        position = 0
        other = []
        for entry in sorted(group, key=lambda e: (-e.counts["data"], e.engine, e.version)):
            if entry.counts["runner_error"]:
                other.append(row("Provisional", entry))
            elif entry.role != "engine":
                other.append(row(entry.role.capitalize(), entry))
            else:
                position += 1
                if entry.counts["data"] != previous:
                    rank = position
                    previous = entry.counts["data"]
                lines.append(row(rank, entry))
        lines.extend(other)
    return "\n".join(lines)


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=unique_keys)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--apache", action="store_true")
    parser.add_argument("--reference", metavar="REPORT", help="check a fresh Spark SQL reference run")
    for flag in ("entry", "control", "translation"):
        parser.add_argument(f"--{flag}", nargs=3, action="append", default=[],
                            metavar=("ENGINE", "VERSION", "REPORT"))
    args = parser.parse_args()
    expected = cases()
    version = REFERENCE["suites"][0]["spark_version"]
    seen = set()
    entries = []
    path = args.reference
    try:
        baseline = load(path) if path else REFERENCE
        counts = score(baseline, expected)
        if baseline.get("input_mode", "sql") != "sql" or counts["passed"] != counts["total"]:
            parser.error("the Spark reference must pass every case using SQL inputs")
        reference = Entry("Apache Spark", version, score(baseline, expected, args.apache))
        seen.add((reference.engine, version, "sql"))
        for role, reports in (("engine", args.entry), ("control", args.control),
                              ("translation", args.translation)):
            for name, version, path in reports:
                if not all(re.fullmatch(r"[\w.+@ /()-]+", s) and s == s.strip() for s in (name, version)):
                    parser.error("invalid engine or version label")
                report = load(path)
                counts = score(report, expected, args.apache)
                mode = report.get("input_mode", "sql")
                key = name, version, mode
                if key in seen:
                    parser.error(f"duplicate {mode} entry for {name} {version}")
                seen.add(key)
                entries.append(Entry(name, version, counts, role, mode))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
        parser.error(f"{path} {exc}")
    print(render(entries, reference, args.apache))


if __name__ == "__main__":
    main()
