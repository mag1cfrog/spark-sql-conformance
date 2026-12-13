"""Build Markdown tables from complete Spark SQL Conformance JSON reports.

    python3 leaderboard/board.py --spark-version 4.3.0 --entry "My engine" 1.0 report.json

Repeat --entry with a full report for each engine and input mode. SQL and
Arrow reports go in separate tables. Use --control and --translation for
unranked comparisons. Add --apache to show only Apache golden queries.
Choose one Spark reference per invocation. Reports must use exact comparison.
"""

import argparse
from collections import Counter
from dataclasses import dataclass
import json
import math
from pathlib import Path
import re


HERE = Path(__file__).resolve().parent
REFERENCES = HERE / "references"
VERSIONS = sorted(p.name for p in REFERENCES.iterdir() if p.is_dir() and re.fullmatch(r"\d+\.\d+\.\d+", p.name))
DEFAULT_VERSION = "4.2.0"
FIXTURES = {"registered": "registered-queries", "documented": "documented", "apache": "apache",
            "regressions": "regressions"}
OPTIONAL_COUNTS = ("input_error", "engine_error", "timeout")
KINDS = ("value_mismatch", "type_mismatch", "error_mismatch", "unsupported", "runner_error",
         *OPTIONAL_COUNTS)


class Reference:
    """Load the pins and expected outcomes independently of the submitted runs."""

    def __init__(self, version=DEFAULT_VERSION):
        if version not in VERSIONS:
            raise ValueError(f"Unknown Spark reference {version}")
        self.version = version
        self.directory = REFERENCES / version
        self.root = HERE.parent / "fixtures" / "references" / version
        self.sql = load(self.directory / "sql.json")
        self.arrow = load(self.directory / "arrow.json")
        if self.arrow["spark_version"] != version or any(
            s["spark_version"] != version for s in self.sql["suites"]
        ):
            raise ValueError(f"Reference pins do not match Spark {version}")
        self.fixtures = {name: load(self.root / f"{stem}.json") for name, stem in FIXTURES.items()}
        self.expected = {
            name: {(c["id"], c["ansi"]): "error" in c for c in fixture["cases"]}
            for name, fixture in self.fixtures.items()
        }
        inputs = load(self.root / "arrow-inputs.json")
        if (self.arrow["cases"] != sum(map(len, self.expected.values()))
                or self.arrow["inputs"] != len(inputs)
                or self.arrow["tables"] != sum(map(len, inputs.values()))
                or self.arrow["fingerprints"].keys() != FIXTURES.keys()):
            raise ValueError(f"Inconsistent Spark {version} Arrow inputs")


def check_counts(report, counts):
    if "float_tolerance" in report:
        raise ValueError("leaderboard reports require exact comparison")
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


def check_suite(suite, reference, pin, mode):
    name = suite["name"]
    expected = reference.expected[name]
    digest = reference.arrow["fingerprints"][name] if mode == "arrow" else pin["suite_sha256"]
    if suite["suite_sha256"] != digest:
        raise ValueError(f"{name} does not match the pinned {mode} inputs and reference")
    for field in ("profile", "spark_version"):
        if suite[field] != pin[field]:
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


def score(report, reference, apache=False):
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
    for ref in reference.sql["suites"]:
        name = ref["name"]
        results[name] = check_suite(suites[name], reference, ref, mode)
        total.update(results[name])
    check_counts(report, total)
    if apache:
        counts = results["apache"]
        counts["other_runner_errors"] = total["runner_error"] - counts["runner_error"]
        return counts
    return total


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
        f"Spark {reference.version}. {scope}. Data and Schema cover {reference.counts['rows']:,} cases. "
        f"Full covers {reference.counts['total']:,}.",
        "",
        "Ranked by Data within each input mode. Errors and timeouts count as failures. "
        "A runner error in any suite makes the run provisional and unranked."
        + (" The table counts only Apache errors." if apache else ""),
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
            if entry.counts["runner_error"] or entry.counts.get("other_runner_errors"):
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
    parser.add_argument("--spark-version", choices=VERSIONS, default=DEFAULT_VERSION)
    parser.add_argument("--apache", action="store_true")
    parser.add_argument("--reference", metavar="REPORT", help="check a fresh Spark SQL reference run")
    for flag in ("entry", "control", "translation"):
        parser.add_argument(f"--{flag}", nargs=3, action="append", default=[],
                            metavar=("ENGINE", "VERSION", "REPORT"))
    args = parser.parse_args()
    expected = Reference(args.spark_version)
    version = expected.version
    seen = set()
    entries = []
    path = args.reference
    try:
        baseline = load(path) if path else expected.sql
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
