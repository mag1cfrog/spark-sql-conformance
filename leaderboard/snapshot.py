"""Build the standalone leaderboard for the documentation site.

Run python3 -B leaderboard/snapshot.py to render the pinned results. To
refresh them, update roster.json and add --reports DIR --date YYYY-MM-DD.
Supply DIR/SPARK_VERSION/ENGINE-MODE/report.html for every reference and
roster entry. Use full reports with all suites and exact comparisons.
"""
import argparse
import base64
from datetime import date
from hashlib import sha256
from html import escape
import json
from pathlib import Path

import board


HERE = Path(__file__).resolve().parent
CODES = dict(zip(board.KINDS, "VTEURIXW", strict=True))
# P = pass. N = only a top-level column name differs.
ROSTER = board.load(HERE / "roster.json")


def case_list(reference):
    # The SQL, inputs and expected answer all participate in deduplication.
    # Keep answers as text so large integers survive the JavaScript round trip.
    cases = []
    for name, fixture in reference.fixtures.items():
        for c in fixture["cases"]:
            result = {k: c[k] for k in ("error", "types", "schema", "rows") if k in c}
            result = c.get("result", result)
            views = c.get("views") or fixture["tables"]
            if views:
                result = dict(views=views, expected=result)
            cases.append((name, c["id"], int(c["ansi"]), int("error" in c), c["sql"],
                          json.dumps(result, ensure_ascii=False, indent=2)))
    return cases


def read_report(path, mode, reference, cases):
    status, _, _ = score_report(path, mode, reference, cases)
    return status


def score_report(path, mode, reference, cases):
    _, start, rest = path.read_text(encoding="utf-8").partition('id="report">')
    payload, end, _ = rest.partition('</script>')
    if not start or not end:
        raise ValueError(f"Missing or incomplete report in {path}")
    report = json.loads(payload, object_pairs_hook=board.unique_keys)
    if report["input_mode"] != mode:
        raise ValueError(f"Incorrect input mode for {path}")
    counts = board.score(report, reference)
    expected = reference.expected
    by_case = {}
    for suite in report["suites"]:
        name = suite["name"]
        if len(suite["cases"]) != len(expected[name]):
            raise ValueError(f"Incomplete case list for {name} in {path}")
        failures = {(f["id"], f["ansi"]): f for f in suite["failures"]}
        renamed = 0
        for c in suite["cases"]:
            if "within_tolerance" in c:
                raise ValueError(f"Unexpected tolerance in {name} in {path}")
            key = c["id"], c["ansi"]
            if (type(c["ansi"]) is not bool or c["expected_error"] is not expected[name][key]
                    or (name, *key) in by_case or failures.get(key) != c["failure"]):
                raise ValueError(f"Invalid case {name} {key} in {path}")
            code = CODES[c["failure"]["kind"]] if c["failure"] else "P"
            if type(c["column_names_only"]) is not bool:
                raise ValueError(f"Invalid column name flag at {key}")
            if c["column_names_only"]:
                if code != "T" or c["expected_error"]:
                    raise ValueError(f"Invalid column name difference at {key}")
                code = "N"
                renamed += 1
            by_case[name, *key] = c["sql"], code, c.get("actual")
        if renamed != suite["row_comparison"]["column_names_only"]:
            raise ValueError(f"Inconsistent column name counts for {name} in {path}")
    result = []
    actual = {}
    for index, (name, ident, ansi, _, sql, _) in enumerate(cases):
        query, code, answer = by_case[name, ident, ansi]
        if query != sql:
            raise ValueError(f"SQL differs at {ident}")
        result.append(code)
        if code != "P":
            actual[str(index)] = answer
    status = "".join(result)
    if status.count("P") != counts["passed"] or status.count("N") != counts["data"] - counts["schema"]:
        raise ValueError(f"Inconsistent case counts in {path}")
    return status, counts, actual


def spark_path(reference, runtime):
    return reference.directory / "spark" / f"{runtime}.json"


def spark_result(reference, runtime, cases, status, actual):
    # Positional outcomes must stay bound to this exact reference and case order.
    if (not isinstance(status, str) or len(status) != len(cases) or set(status) - set("PNVTEUIX")
            or any(c[3] and code == "N" for c, code in zip(cases, status))):
        raise ValueError(f"Invalid Spark {runtime} outcomes against {reference.version}")
    failed = {str(i) for i, code in enumerate(status) if code != "P"}
    if (not isinstance(actual, dict) or actual.keys() != failed
            or not all(isinstance(s, str) and s.strip() for s in actual.values())):
        raise ValueError(f"Missing or unexpected Spark {runtime} answers against {reference.version}")
    return dict(reference=reference.version, runtime=runtime,
                suites={s["name"]: s["suite_sha256"] for s in reference.sql["suites"]},
                status=status, actual=actual)


def spark_runs(reference, cases):
    others = set(board.VERSIONS) - {reference.version}
    if {p.stem for p in (reference.directory / "spark").glob("*.json")} != others:
        raise ValueError(f"Wrong set of Spark comparisons for {reference.version}. Run spark_versions.py --update")
    for runtime in board.VERSIONS:
        if runtime == reference.version:
            continue
        record = board.load(spark_path(reference, runtime))
        status, actual = record["status"], record["actual"]
        if record != spark_result(reference, runtime, cases, status, actual):
            raise ValueError(f"Stale comparison of Spark {runtime} against {reference.version}")
        yield dict(id=f"spark-{runtime}", name="Apache Spark", version=runtime,
                   role="version", mode="sql", status=status, actual=actual)


def validate(snapshot, reference, cases):
    if snapshot["spark_version"] != reference.version:
        raise ValueError("Snapshot belongs to a different Spark reference")
    keys = [(item["id"], m) for item in ROSTER for m in item["modes"]]
    if set(snapshot["runs"]) != {f"{key}-{mode}" for key, mode in keys}:
        raise ValueError("Incomplete set of reports")
    if snapshot["roster_sha256"] != roster_hash():
        raise ValueError("Snapshot belongs to a different list of engines or versions")
    if snapshot["fixtures"] != fixture_hashes(reference):
        raise ValueError("Snapshot belongs to different fixtures")
    for key, mode in keys:
        status = snapshot["runs"][f"{key}-{mode}"]
        if len(status) != len(cases) or set(status) - set("PNVTEURIXW"):
            raise ValueError(f"Invalid outcomes for {key} {mode}")
        if any(c[3] and o == "N" for c, o in zip(cases, status)):
            raise ValueError(f"Expected error marked as a column rename in {key}")
        if key == "spark" and status != "P" * len(cases):
            raise ValueError("The Spark reference must pass every case")


def roster_hash():
    return sha256(json.dumps(ROSTER, sort_keys=True).encode()).hexdigest()


def fixture_hashes(reference):
    root = reference.root
    return {stem: sha256((root / f"{stem}.json").read_bytes()).hexdigest()
            for stem in [*board.FIXTURES.values(), "arrow-inputs"]}


def capture(directory, captured, reference, cases):
    runs = {}
    for item in ROSTER:
        for mode in item["modes"]:
            name = f"{item['id']}-{mode}"
            path = directory / reference.version / name / "report.html"
            runs[name] = read_report(path, mode, reference, cases)
    return dict(spark_version=reference.version, date=captured.isoformat(),
                roster_sha256=roster_hash(), fixtures=fixture_hashes(reference), runs=runs)


def page(reports=None, captured=None):
    if board.DEFAULT_VERSION not in board.VERSIONS:
        raise ValueError("Missing default Spark reference")
    pool = {}
    versions = {}
    updates = {}
    for version in board.VERSIONS:
        reference = board.Reference(version)
        cases = case_list(reference)
        path = reference.directory / "snapshot.json"
        if reports:
            snapshot = capture(reports, captured, reference, cases)
            updates[path] = snapshot
        else:
            snapshot = board.load(path)
        validate(snapshot, reference, cases)
        runs = [dict(id=item["id"], name=item["engine"],
                     version=version if item["role"] == "reference" else item["version"],
                     role=item["role"], mode=m, status=snapshot["runs"][f"{item['id']}-{m}"])
                for item in ROSTER for m in item["modes"]]
        runs.extend(spark_runs(reference, cases))
        versions[version] = dict(date=snapshot["date"], runs=runs,
                                 cases=[pool.setdefault(c, len(pool)) for c in cases])
    # Only replace the pinned results after every version has passed validation.
    for path, snapshot in updates.items():
        path.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    data = json.dumps(dict(default=board.DEFAULT_VERSION, versions=versions, cases=list(pool)),
                      separators=(",", ":"), ensure_ascii=False).replace("<", r"\u003c")
    html = (HERE / "index.html").read_text(encoding="utf-8")
    fonts = HERE / "fonts"
    for name in ("Inter", "Serif", "SerifItalic"):
        face = fonts / (name + ".woff2")
        html = html.replace("@" + face.stem + "@", base64.b64encode(face.read_bytes()).decode())
    notice = "\n".join(p.read_text(encoding="utf-8") for p in
                       [HERE.parent / "NOTICE", HERE.parent / "LICENSE", *sorted(fonts.glob("*.txt"))])
    return (html.replace("/*STYLE*/", (HERE / "style.css").read_text(encoding="utf-8"))
            .replace("/*SCRIPT*/", (HERE / "app.js").read_text(encoding="utf-8"))
            .replace("@NOTICE@", escape(notice)).replace("@RESULTS@", data))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--reports", type=Path, help="read SPARK_VERSION/ENGINE-MODE/report.html files")
    cli.add_argument("--date", type=date.fromisoformat)
    opts = cli.parse_args()
    if opts.reports and not opts.date:
        cli.error("Supply the measurement date with --date YYYY-MM-DD")
    output = HERE.parent / "docs/public/leaderboard.html"
    output.write_text(page(opts.reports, opts.date), encoding="utf-8")
