"""Test the CLI's stdin, stdout and exit codes with a Python child."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


def adapter(mode):
    batch = json.load(sys.stdin)
    # Option-like arguments after the program must reach the child unchanged.
    assert sys.argv[3:] == ["--suite", "child argument"]
    assert all(set(q) == {"id", "sql", "ansi"} for q in batch["cases"])
    if mode == "crash":
        print("engine stopped", file=sys.stderr)
        sys.exit(9)
    if mode == "invalid":
        print("not JSON")
        return

    reply = []
    for case in batch["cases"]:
        entry = {"id": case["id"], "ansi": case["ansi"]}
        if mode == "sql_error" and case["id"] == "try_element_at.sql#1":
            entry["error"] = "INVALID_INDEX_OF_ZERO"
        elif mode == "broken":
            entry["runner_error"] = "timeout"
        elif mode == "changed" and case["ansi"]:
            entry["error"] = "OTHER_CONDITION"
        elif mode == ("only_false" if case["ansi"] else "only_true"):
            entry["unsupported"] = "missing mode"
        elif case["id"] == "empty_rollup":
            entry["result"] = {
                "schema": [{"name": "n", "type": "long"}, {"name": "total", "type": "long"}],
                "rows": [["0", None]],
            }
        else:
            entry["unsupported"] = "no implementation"
        reply.append(entry)
    if mode == "duplicate":
        reply.append(reply[0])
    print("diagnostics", file=sys.stderr)
    json.dump(reply[::-1], sys.stdout)


class Cli(unittest.TestCase):
    def run_cli(self, *args, mode="partial"):
        return subprocess.run(
            ["cargo", "run", "--locked", "--quiet", "--", *args, sys.executable,
             str(Path(__file__).resolve()), "--adapter", mode, "--suite", "child argument"],
            cwd=ROOT, text=True, capture_output=True, timeout=180,
        )

    def test_all_suites_share_one_json_report(self):
        result = self.run_cli("run", "--format", "json", "--")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["report_version"], 1)
        self.assertEqual([s["name"] for s in report["suites"]],
                         ["registered", "documented", "apache"])
        total = sum(s["summary"]["total"] for s in report["suites"])
        self.assertEqual(report["summary"]["total"], total)
        self.assertEqual(report["summary"]["passed"], 2)
        self.assertEqual(report["coverage"], {
            "expected_rows": {"passed": 2, "total": 4610},
            "expected_sql_error": {"passed": 0, "total": 1199},
        })
        self.assertEqual(report["suites"][1]["coverage"]["expected_sql_error"]["total"], 184)
        self.assertEqual(report["summary"]["unsupported"], total - 2)
        self.assertAlmostEqual(report["summary"]["compatibility_percent"], 200 / total)
        self.assertEqual(report["suites"][0]["failures"][0]["kind"], "unsupported")
        self.assertIn("diagnostics", result.stderr)

    def test_matching_sql_error_has_its_own_count(self):
        result = self.run_cli("run", "--case", "try_element_at.sql#1", "--format", "json",
                              "--", mode="sql_error")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["coverage"], {
            "expected_rows": {"passed": 0, "total": 0},
            "expected_sql_error": {"passed": 1, "total": 1},
        })
        self.assertEqual(report["suites"][0]["coverage"], report["coverage"])

    def test_original_invocation_still_runs_registered_only(self):
        result = self.run_cli()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("registered: 2/24 passed", result.stdout)
        self.assertIn("Unsupported: 22", result.stdout)
        self.assertNotIn("documented", result.stdout)

    def test_only_launch_matching_cases_and_modes(self):
        for opts, count in [((), 2), (("--ansi", "false"), 1), (("--ansi", "true"), 1)]:
            with self.subTest(opts=opts):
                result = self.run_cli("run", "--format", "json", "--case", "empty_rollup", *opts, "--")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stderr.count("diagnostics"), 1)
                report = json.loads(result.stdout)
                self.assertEqual([s["name"] for s in report["suites"]], ["registered"])
                self.assertEqual(report["summary"]["total"], count)
                self.assertEqual(report["summary"]["passed"], count)
        result = self.run_cli("run", "--format", "json", "--case", "math.sql#1", "--")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["summary"]["total"], 1)
        self.assertEqual(report["suites"][0]["failures"][0]["id"], "math.sql#1")

    def test_empty_selections_are_errors_without_spawning_children(self):
        for opts in [("--case", "missing"), ("--suite", "apache", "--ansi", "false")]:
            with self.subTest(opts=opts):
                result = self.run_cli("run", "--format", "json", *opts, "--")
                self.assertEqual(result.returncode, 2)
                self.assertNotIn("diagnostics", result.stderr)
                self.assertIn("no cases matched", json.loads(result.stdout)["error"])

    def save_baseline(self, mode):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "before.json"
        before = self.run_cli("run", "--case", "empty_rollup", "--format", "json", "--", mode=mode)
        self.assertEqual(before.returncode, 1, before.stderr)
        path.write_text(before.stdout, encoding="utf-8")
        return path

    def test_compare_individual_modes_even_when_the_pass_count_is_unchanged(self):
        path = self.save_baseline("only_false")
        args = ("run", "--case", "empty_rollup", "--format", "json", "--baseline", str(path), "--")
        result = self.run_cli(*args, mode="only_true")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["summary"]["passed"], 1)
        diff = report["comparison"]
        self.assertEqual(diff["regressions"], [{
            "suite": "registered", "id": "empty_rollup", "ansi": False,
            "before": None, "after": "unsupported",
        }])
        self.assertEqual(diff["fixes"], [{
            "suite": "registered", "id": "empty_rollup", "ansi": True,
            "before": "unsupported", "after": None,
        }])
        same = self.run_cli(*args, mode="only_false")
        self.assertEqual(same.returncode, 0, same.stderr)
        self.assertEqual(json.loads(same.stdout)["comparison"]["unchanged_failures"], 1)
        fixed = self.run_cli(*args)
        self.assertEqual(fixed.returncode, 0, fixed.stderr)
        self.assertEqual(len(json.loads(fixed.stdout)["comparison"]["fixes"]), 1)
        changed = self.run_cli(*args, mode="changed")
        self.assertEqual(changed.returncode, 1, changed.stderr)
        change, = json.loads(changed.stdout)["comparison"]["changed_failures"]
        self.assertEqual((change["before"], change["after"]), ("unsupported", "error_mismatch"))

    def test_text_output_omits_known_failures(self):
        path = self.save_baseline("only_false")
        args = ("run", "--case", "empty_rollup", "--baseline", str(path), "--")
        same = self.run_cli(*args, mode="only_false")
        self.assertEqual(same.returncode, 0, same.stderr)
        self.assertIn("Unchanged failures: 1", same.stdout)
        self.assertNotIn("empty_rollup", same.stderr)
        changed = self.run_cli(*args, mode="only_true")
        self.assertEqual(changed.returncode, 1, changed.stderr)
        self.assertIn("empty_rollup ANSI=false", changed.stderr)
        self.assertIn("Fixed registered: empty_rollup ANSI=true", changed.stdout)

    def test_a_baseline_never_excuses_runner_errors_or_reference_failures(self):
        path = self.save_baseline("broken")
        result = self.run_cli("run", "--case", "empty_rollup", "--baseline", str(path), "--", mode="broken")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Runner error: 2", result.stdout)
        reference = self.run_cli("reference", "--baseline", str(path))
        self.assertEqual(reference.returncode, 2)
        self.assertIn("does not accept --baseline", reference.stderr)

    def test_inconsistent_or_unrelated_baselines_cannot_produce_a_score(self):
        path = self.save_baseline("only_false")
        original = path.read_text(encoding="utf-8")
        for field in ["version", "digest", "spark", "unknown", "duplicate", "summary", "mode", "broken"]:
            with self.subTest(field=field):
                report = json.loads(original)
                suite = report["suites"][0]
                opts = []
                if field == "version":
                    report["report_version"] = 42
                elif field == "digest":
                    suite["suite_sha256"] = "0" * 64
                elif field == "spark":
                    suite["spark_version"] = "4.1.0"
                elif field == "unknown":
                    suite["failures"][0]["id"] = "not_in_selection"
                elif field == "duplicate":
                    report["suites"].append(suite)
                elif field == "summary":
                    report["summary"]["passed"] = 2
                elif field == "mode":
                    opts = ["--ansi", "true"]
                elif field == "broken":
                    report = {"report_version": 1, "error": "adapter stopped"}
                path.write_text(json.dumps(report), encoding="utf-8")
                result = self.run_cli("run", "--format", "json", "--case", "empty_rollup",
                                      *opts, "--baseline", str(path), "--")
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertNotIn("diagnostics", result.stderr)
                body = json.loads(result.stdout)
                self.assertIn("baseline", body["error"])
                self.assertNotIn("summary", body)

    def test_no_partial_score_for_invalid_or_aborted_batches(self):
        for mode in ["duplicate", "invalid", "crash"]:
            with self.subTest(mode=mode):
                result = self.run_cli("run", "--suite", "registered", "--format", "json", "--", mode=mode)
                self.assertEqual(result.returncode, 2, result.stderr)
                report = json.loads(result.stdout)
                self.assertIn("registered", report["error"])
                self.assertNotIn("summary", report)

    def test_reference_rejects_an_external_executor(self):
        result = self.run_cli("reference")
        self.assertEqual(result.returncode, 2)
        self.assertIn("reference does not take", result.stderr)

    def test_reject_invalid_options_before_launching_the_child(self):
        for args in [("--suite", "bad"), ("--format", "bad"), ("--case", ""),
                     ("--ansi", "bad"), ("--unknown",)]:
            with self.subTest(args=args):
                result = self.run_cli("run", *args)
                self.assertEqual(result.returncode, 2)
                self.assertIn("usage:", result.stderr)
                self.assertNotIn("diagnostics", result.stderr)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--adapter"]:
        adapter(sys.argv[2])
    else:
        unittest.main()
