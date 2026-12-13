"""Validate the release artifact without downloading or starting any engine."""
import copy
from datetime import date
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import board
import snapshot


class Snapshot(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ref = board.Reference()
        cls.cases = snapshot.case_list(cls.ref)
        cls.result = board.load(cls.ref.directory / "snapshot.json")

    def test_offline_page_round_trips_sql_answers_and_results_for_each_reference(self):
        page = snapshot.page()
        payload = page.split('id="results">', 1)[1].split("</script>", 1)[0]
        parsed = json.loads(payload)
        self.assertEqual(parsed["default"], "4.2.0")
        self.assertEqual(set(parsed["versions"]), set(board.VERSIONS))
        self.assertEqual(page.count("data:font/woff2;base64,"), 3)
        self.assertNotIn("/*SCRIPT*/", page)
        self.assertLess(len(parsed["cases"]), sum(len(v["cases"]) for v in parsed["versions"].values()))
        for version, data in parsed["versions"].items():
            reference = board.Reference(version)
            cases = [tuple(parsed["cases"][i]) for i in data["cases"]]
            self.assertEqual(cases, snapshot.case_list(reference))
            self.assertIn("customers", json.loads(cases[0][5])["views"])
            for case in cases:
                answer = json.loads(case[5])
                self.assertEqual("error" in answer.get("expected", answer), bool(case[3]))
            results = board.load(reference.directory / "snapshot.json")
            self.assertEqual({f"{r['id']}-{r['mode']}": r["status"] for r in data["runs"] if "actual" not in r},
                             results["runs"])
            self.assertEqual([r["version"] for r in data["runs"] if r["role"] == "reference"], [version])
            cross = [r for r in data["runs"] if "actual" in r]
            self.assertCountEqual([r["version"] for r in cross], set(board.VERSIONS) - {version})
            for run in cross:
                self.assertEqual((run["mode"], run["role"]), ("sql", "version"))
                record = board.load(snapshot.spark_path(reference, run["version"]))
                self.assertEqual(run["status"], record["status"])
                self.assertEqual(run["actual"], record["actual"])

    def test_spark_comparisons_reject_stale_or_incomplete_records(self):
        runtime = next(v for v in board.VERSIONS if v != self.ref.version)
        original = board.load(snapshot.spark_path(self.ref, runtime))
        for edit in [
            lambda d: d.update(reference=runtime),
            lambda d: d.update(runtime=self.ref.version),
            lambda d: d["suites"].pop("apache"),
            lambda d: d.update(status=d["status"][:-1]),
            lambda d: d.update(status="R" + d["status"][1:]),
            lambda d: d["actual"].pop(next(iter(d["actual"]))),
            lambda d: d["actual"].update({"-1": "extra"}),
        ]:
            data = copy.deepcopy(original)
            edit(data)
            with patch.object(board, "load", return_value=data), self.assertRaises(ValueError):
                list(snapshot.spark_runs(self.ref, self.cases))
        with patch.object(Path, "glob", return_value=[]), self.assertRaisesRegex(ValueError, "set of Spark"):
            list(snapshot.spark_runs(self.ref, self.cases))

    def test_html_escapes_sql_and_keeps_changed_answers_separate(self):
        original = snapshot.case_list

        def modified(reference):
            cases = original(reference)
            cases[0] = (*cases[0][:4], "SELECT '</script><img>'", reference.version)
            return cases

        with patch.object(snapshot, "case_list", modified):
            page = snapshot.page()
        payload = page.split('id="results">', 1)[1].split("</script>", 1)[0]
        parsed = json.loads(payload)
        for version, data in parsed["versions"].items():
            self.assertEqual(parsed["cases"][data["cases"][0]][4:], ["SELECT '</script><img>'", version])

    def test_incomplete_refresh_does_not_write_partial_results(self):
        with patch.object(snapshot, "capture", side_effect=[self.result, ValueError("bad report")]):
            with patch.object(Path, "write_text") as write:
                with self.assertRaisesRegex(ValueError, "bad report"):
                    snapshot.page(Path("runs"), date(2026, 12, 12))
                write.assert_not_called()

    def test_reject_stale_engines_fixtures_and_incomplete_output(self):
        for edit in [
            lambda d: d.update(spark_version="4.3.0"),
            lambda d: d.update(roster_sha256="other"),
            lambda d: d["fixtures"].pop("arrow-inputs"),
            lambda d: d["runs"].pop(next(iter(d["runs"]))),
            lambda d: d["runs"].update({"spark-sql": "P"}),
            lambda d: d["runs"].update({"spark-sql": "V" * len(self.cases)}),
        ]:
            data = copy.deepcopy(self.result)
            edit(data)
            with self.assertRaises(ValueError):
                snapshot.validate(data, self.ref, self.cases)

    def test_reject_tolerant_or_mismatched_html_case(self):
        report = copy.deepcopy(self.ref.sql)
        for suite in report["suites"]:
            suite["cases"] = [
                dict(id=ident, ansi=bool(ansi), expected_error=bool(error), sql=sql,
                     failure=None, column_names_only=False)
                for name, ident, ansi, error, sql, _ in self.cases if name == suite["name"]
            ]
        case = report["suites"][0]["cases"][0]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "report.html"

            def read():
                path.write_text('<script id="report">' + json.dumps(report) + '</script>', encoding="utf-8")
                return snapshot.read_report(path, "sql", self.ref, self.cases)

            self.assertEqual(read(), "P" * len(self.cases))
            case["within_tolerance"] = True
            with self.assertRaisesRegex(ValueError, "tolerance"):
                read()
            del case["within_tolerance"]
            case["sql"] = "SELECT 0"
            with self.assertRaisesRegex(ValueError, "SQL differs"):
                read()

    def test_no_rename_for_an_expected_error(self):
        data = copy.deepcopy(self.result)
        key = next(k for k in data["runs"] if k != "spark-sql")
        i = next(i for i, case in enumerate(self.cases) if case[3])
        status = data["runs"][key]
        data["runs"][key] = status[:i] + "N" + status[i+1:]
        with self.assertRaisesRegex(ValueError, "Expected error"):
            snapshot.validate(data, self.ref, self.cases)
