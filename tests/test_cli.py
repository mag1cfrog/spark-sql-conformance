"""Test the CLI's stdin, stdout and exit codes with a Python child."""

import json
from pathlib import Path
import subprocess
import sys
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
        if case["id"] == "empty_rollup":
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
        self.assertEqual(report["summary"]["unsupported"], total - 2)
        self.assertAlmostEqual(report["summary"]["compatibility_percent"], 200 / total)
        self.assertEqual(report["suites"][0]["failures"][0]["kind"], "unsupported")
        self.assertIn("diagnostics", result.stderr)

    def test_original_invocation_still_runs_registered_only(self):
        result = self.run_cli()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("registered: 2/24 passed", result.stdout)
        self.assertIn("Unsupported: 22", result.stdout)
        self.assertNotIn("documented", result.stdout)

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
        for args in [("--suite", "bad"), ("--format", "bad"), ("--unknown",)]:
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
