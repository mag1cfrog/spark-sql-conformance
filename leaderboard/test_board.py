import copy
import json
import subprocess
import sys
import tempfile
from pathlib import Path
import unittest

import board


class Leaderboard(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.expected = board.Reference()
        # Ask the actual checker to validate the pinned hashes and produce
        # failures including three queries with only a column name difference.
        cls.reports = {}
        cls.arrows = {}
        # Verify the Arrow digests against the actual request generator,
        # independent of the pinned SQL reference. No engine is needed.
        adapter = """
import json, sys
batch = json.load(sys.stdin)
assert batch["input_mode"] == "arrow"
kinds = ["input_error", "engine_error", "timeout", "runner_error"]
json.dump([dict(id=q["id"], ansi=q["ansi"], **{kinds[i % 4]: "failed"})
           for i, q in enumerate(batch["cases"])], sys.stdout)
"""
        def check(version, features, args):
            run = subprocess.run(
                ["cargo", "run", "--quiet", "--locked", *features, "--",
                 "run", "--spark-version", version, "--format", "json", *args],
                cwd=board.HERE.parent, capture_output=True,
            )
            if run.returncode != 1:
                raise RuntimeError((run.stderr + run.stdout)[:500])
            return json.loads(run.stdout)

        for version in board.VERSIONS:
            cls.reports[version] = check(version, [], [
                "--baseline", str(board.REFERENCES / version / "sql.json"), "--", sys.executable,
                "tests/test_cli.py", "--adapter", "renamed", "--suite", "child argument",
            ])
            cls.arrows[version] = check(version, ["--features", "arrow"], [
                "--inputs", "arrow", "--", sys.executable, "-c", adapter,
            ])
        cls.report = cls.reports[board.DEFAULT_VERSION]
        cls.arrow = cls.arrows[board.DEFAULT_VERSION]

    def test_each_reference_accepts_only_its_own_sql_and_arrow_reports(self):
        for version, rows, total in (("4.2.0", 7593, 9757), ("4.3.0", 7652, 9802)):
            reference = board.Reference(version)
            for reports in (self.reports, self.arrows):
                for other, report in reports.items():
                    if other == version:
                        counts = board.score(report, reference)
                        self.assertEqual((counts["rows"], counts["total"]), (rows, total))
                    else:
                        with self.assertRaisesRegex(ValueError, "pinned"):
                            board.score(report, reference)
            self.assertEqual(board.score(reference.sql, reference)["passed"], total)

    def test_cli_selects_the_reference_explicitly(self):
        pin = str(board.REFERENCES / "4.3.0" / "sql.json")
        command = [sys.executable, str(board.HERE / "board.py"), "--reference", pin]
        run = subprocess.run(command, text=True, capture_output=True)
        self.assertEqual(run.returncode, 2)
        run = subprocess.run(command + ["--spark-version", "4.3.0"], text=True, capture_output=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("7,652", run.stdout)
        self.assertIn("| Ref | Apache Spark | 4.3.0 |", run.stdout)

    def test_complete_reference(self):
        for apache, rows, total in ((False, 7593, 9757), (True, 4264, 6085)):
            result = board.score(self.expected.sql, self.expected, apache)
            self.assertEqual((result["rows"], result["data"], result["schema"]), (rows,) * 3)
            self.assertEqual((result["passed"], result["total"]), (total, total))

    def test_unsupported_stays_in_denominator(self):
        result = board.score(self.report, self.expected)
        self.assertEqual(result["unsupported"], 9754)
        self.assertEqual((result["data"], result["schema"], result["passed"]), (3, 0, 0))
        self.assertEqual(result["rows"], 7593)
        self.assertEqual(board.score(self.report, self.expected, apache=True)["data"], 1)

    def test_reject_incomparable_reports(self):
        def repeat_failure(report):
            failures = report["suites"][0]["failures"]
            failures[1] = failures[0]

        for edit in (
            lambda r: r.update(input_mode="arrow"),
            lambda r: r.update(input_mode="other"),
            lambda r: r.update(profile="data"),
            lambda r: r.update(report_version=2),
            lambda r: r.update(float_tolerance={"relative": 0.1}),
            lambda r: r["suites"][0].update(float_tolerance={"absolute": 0.1}),
            lambda r: r["suites"].pop(),
            lambda r: r["suites"].append(r["suites"][0]),
            lambda r: r["suites"][0].update(suite_sha256="stale"),
            lambda r: r["suites"][1].update(spark_version="4.1.0"),
            lambda r: r["suites"][2].update(profile="schema"),
            lambda r: r["summary"].update(total=1),
            lambda r: r["summary"].update(compatibility_percent=100),
            lambda r: r["summary"].update(engine_error=1),
            lambda r: r["summary"].update(input_error=False),
            lambda r: r["coverage"]["expected_sql_error"].update(passed=False),
            lambda r: r["suites"][0]["failures"][0].update(kind="unknown"),
            lambda r: r["row_comparison"].update(data_passed=7594),
            lambda r: r["suites"][0]["coverage"]["expected_rows"].update(total=2),
            lambda r: r["suites"][0]["failures"].pop(),
            lambda r: r["suites"][0]["failures"][0].update(id="unknown"),
            repeat_failure,
            lambda r: r["suites"][0]["row_comparison"].update(column_names_only=3),
        ):
            with self.subTest(line=edit.__code__.co_firstlineno):
                report = copy.deepcopy(self.report)
                edit(report)
                with self.assertRaises(ValueError):
                    board.score(report, self.expected)

    def test_rank_by_data_with_ties_and_provisional_results(self):
        best = board.score(self.expected.sql, self.expected)
        low = board.score(self.report, self.expected)
        ref = board.Entry("Spark", "4.2.0", best)
        result = board.render([
            board.Entry("Low", "1", low),
            board.Entry("Z", "1", best),
            board.Entry("Broken", "1", dict(best, runner_error=1)),
            board.Entry("A", "1", best),
        ], ref)
        rows = [line for line in result.splitlines() if line.startswith("| ")]
        self.assertEqual([line.split("|")[1].strip() for line in rows[2:]], ["Ref", "1", "1", "3", "Provisional"])
        self.assertIn("| 1 | A |", rows[3])
        self.assertIn("| 3 | Low | 1 | 0.04% | 0.00% | 0.00% |", rows[5])
        self.assertIn("| Provisional | Broken | 1 |", rows[6])

    def test_arrow_inputs_have_separate_hashes_and_counts(self):
        result = board.score(self.arrow, self.expected)
        self.assertEqual(result["data"], 0)
        self.assertEqual(result["rows"], 7593)
        for kind in ("input_error", "engine_error", "timeout", "runner_error"):
            self.assertGreater(result[kind], 0)
            wrong = copy.deepcopy(self.arrow)
            wrong["summary"].pop(kind)
            with self.assertRaisesRegex(ValueError, kind):
                board.score(wrong, self.expected)
        for field in ("input_mode", "suite_sha256"):
            wrong = copy.deepcopy(self.arrow)
            if field == "input_mode":
                del wrong[field]
            else:
                wrong["suites"][2][field] = "stale"
            with self.assertRaisesRegex(ValueError, "pinned"):
                board.score(wrong, self.expected, apache=True)

    def test_only_runner_failures_remove_the_rank(self):
        low = board.score(self.report, self.expected)
        ref = board.Entry("Spark", "4.2.0", board.score(self.expected.sql, self.expected))
        entries = []
        for kind in ("input_error", "engine_error", "timeout", "runner_error"):
            r = copy.deepcopy(self.report)
            block = r["suites"][0]
            f = next(x for x in block["failures"] if x["kind"] == "unsupported")
            f["kind"] = kind
            for summary in (block["summary"], r["summary"]):
                summary["unsupported"] -= 1
                summary[kind] = 1
            counts = board.score(r, self.expected)
            self.assertEqual(counts["data"], low["data"])
            entries.append(board.Entry(kind, "1", counts))
        output = board.render(entries, ref)
        for kind in ("input_error", "engine_error", "timeout"):
            self.assertIn(f"| 1 | {kind} |", output)
        self.assertIn("| Provisional | runner_error |", output)

    def test_apache_filter_preserves_run_eligibility_and_local_counts(self):
        report = copy.deepcopy(self.report)
        suite = next(s for s in report["suites"] if s["name"] == "registered")
        failure = next(f for f in suite["failures"] if f["kind"] == "unsupported")
        failure["kind"] = "runner_error"
        for summary in (suite["summary"], report["summary"]):
            summary["unsupported"] -= 1
            summary["runner_error"] += 1
        with tempfile.TemporaryDirectory() as tmp:
            command = [sys.executable, str(board.HERE / "board.py"), "--apache"]
            for mode in ("sql", "arrow"):
                report["input_mode"] = mode
                if mode == "arrow":
                    for block in report["suites"]:
                        block["suite_sha256"] = self.expected.arrow["fingerprints"][block["name"]]
                path = Path(tmp) / f"{mode}.json"
                path.write_text(json.dumps(report))
                command.extend(["--entry", mode, "1", str(path)])
            output = subprocess.check_output(command, text=True)
            for mode in ("sql", "arrow"):
                self.assertIn(f"| Provisional | {mode} | 1 |", output)
                row = next(line for line in output.splitlines() if f"| {mode} | 1 |" in line)
                self.assertTrue(row.endswith("| 0 |"), row)

    def test_cli_splits_modes_and_keeps_controls_out_of_the_ranking(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sql = root / "sql.json"
            sql.write_text(json.dumps(self.report))
            arrow = root / "arrow.json"
            arrow.write_text(json.dumps(self.arrow))

            def generate(*args):
                return subprocess.run([sys.executable, str(board.HERE / "board.py"), *args],
                                      text=True, capture_output=True)

            base = ["--entry", "Example", "1", str(sql)]
            run = generate(*base, "--entry", "Example", "1", str(arrow),
                           "--control", "Base", "1", str(sql),
                           "--translation", "Translation", "1", str(sql), "--apache")
            self.assertEqual(run.returncode, 0, run.stderr)
            first, second = run.stdout.split("## Arrow inputs")
            self.assertIn("6,085", first)
            self.assertIn("| 1 | Example |", first)
            self.assertIn("| Control | Base |", first)
            self.assertIn("| Translation | Translation |", first)
            self.assertNotIn("| Ref |", second)
            self.assertIn("| Provisional | Example |", second)
            for flags in [base, ["--reference", str(sql)], ["--reference", str(arrow)],
                          ["--entry", "A|B", "1", str(sql)]]:
                bad = generate(*base, *flags)
                self.assertEqual(bad.returncode, 2)
                self.assertFalse(bad.stdout)
            sql.write_text('{"input_mode": "sql", "input_mode": "arrow"}')
            bad = generate(*base)
            self.assertEqual(bad.returncode, 2)
            self.assertIn("duplicate JSON key", bad.stderr)
