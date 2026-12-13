"""Build the standalone leaderboard for the documentation site.

Run python3 -B leaderboard/snapshot.py to render the pinned results. To
refresh them, update roster.json and add --reports DIR --date YYYY-MM-DD.
DIR must have one ENGINE-MODE/report.html per entry in the roster. Use full
reports with all suites. The engine name and version come from the roster.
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


def case_list():
    return [[name, c["id"], int(c["ansi"]), int("error" in c), c["sql"]]
            for name, stem in board.FIXTURES.items()
            for c in board.load(HERE.parent / "fixtures" / f"{stem}.json")["cases"]]


def reference_details():
    # Keep answers as strings. A JavaScript Number cannot represent every
    # large integer in the recorded results.
    details = []
    for stem in board.FIXTURES.values():
        fixture = board.load(HERE.parent / "fixtures" / f"{stem}.json")
        for c in fixture["cases"]:
            result = {k: c[k] for k in ("error", "types", "schema", "rows") if k in c}
            result = c.get("result", result)
            views = c.get("views") or fixture["tables"]
            if views:
                result = dict(views=views, expected=result)
            details.append(json.dumps(result, ensure_ascii=False, indent=2))
    return details


def read_report(path, mode, expected, cases):
    payload = path.read_text(encoding="utf-8").split('id="report">', 1)[1].split('</script>', 1)[0]
    report = json.loads(payload, object_pairs_hook=board.unique_keys)
    if report["input_mode"] != mode:
        raise ValueError(f"Incorrect input mode for {path}")
    counts = board.score(report, expected)
    by_case = {}
    for suite in report["suites"]:
        name = suite["name"]
        if len(suite["cases"]) != len(expected[name]):
            raise ValueError(f"Incomplete case list for {name} in {path}")
        failures = {(f["id"], f["ansi"]): f for f in suite["failures"]}
        for c in suite["cases"]:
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
            by_case[name, *key] = c["sql"], code
    result = []
    for name, ident, ansi, _, sql in cases:
        query, code = by_case[name, ident, ansi]
        if query != sql:
            raise ValueError(f"SQL differs at {ident}")
        result.append(code)
    status = "".join(result)
    if status.count("P") != counts["passed"] or status.count("N") != counts["data"] - counts["schema"]:
        raise ValueError(f"Inconsistent case counts in {path}")
    return status


def validate(snapshot, cases):
    keys = [(item["id"], m) for item in ROSTER for m in item["modes"]]
    if set(snapshot["runs"]) != {f"{key}-{mode}" for key, mode in keys}:
        raise ValueError("Incomplete set of reports")
    if snapshot["roster_sha256"] != roster_hash():
        raise ValueError("Snapshot belongs to a different list of engines or versions")
    if snapshot["fixtures"] != fixture_hashes():
        raise ValueError("Snapshot belongs to different fixtures")
    for key, mode in keys:
        status = snapshot["runs"][f"{key}-{mode}"]
        if len(status) != len(cases) or set(status) - set("PNVTEURIXW"):
            raise ValueError(f"Invalid outcomes for {key} {mode}")
        if any(c[3] and o == "N" for c, o in zip(cases, status)):
            raise ValueError(f"Expected error marked as a column rename in {key}")
        if key == "spark42" and status != "P" * len(cases):
            raise ValueError("The Spark reference must pass every case")


def roster_hash():
    return sha256(json.dumps(ROSTER, sort_keys=True).encode()).hexdigest()


def fixture_hashes():
    root = HERE.parent / "fixtures"
    return {stem: sha256((root / f"{stem}.json").read_bytes()).hexdigest()
            for stem in [*board.FIXTURES.values(), "arrow-inputs"]}


def capture(directory, captured, cases):
    expected = board.cases()
    runs = {}
    for item in ROSTER:
        for mode in item["modes"]:
            name = f"{item['id']}-{mode}"
            runs[name] = read_report(directory / name / "report.html", mode, expected, cases)
    snapshot = dict(date=captured.isoformat(), roster_sha256=roster_hash(), fixtures=fixture_hashes(), runs=runs)
    validate(snapshot, cases)
    (HERE / "snapshot.json").write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")


def page(snapshot, cases):
    validate(snapshot, cases)
    runs = [dict(id=item["id"], name=item["engine"], version=item["version"],
                 role=item["role"], mode=m, status=snapshot["runs"][f"{item['id']}-{m}"])
            for item in ROSTER for m in item["modes"]]
    data = json.dumps(dict(date=snapshot["date"], cases=cases, runs=runs, details=reference_details()),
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
    cli.add_argument("--reports", type=Path, help="update the snapshot from ENGINE-MODE/report.html files")
    cli.add_argument("--date", type=date.fromisoformat)
    opts = cli.parse_args()
    source = case_list()
    if opts.reports:
        if not opts.date:
            cli.error("Supply the measurement date with --date YYYY-MM-DD")
        capture(opts.reports, opts.date, source)
    output = HERE.parent / "docs/public/leaderboard.html"
    output.write_text(page(board.load(HERE / "snapshot.json"), source), encoding="utf-8")
