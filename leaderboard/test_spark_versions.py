"""Check Spark version selection and report handling without starting a JVM."""

import contextlib
import io
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import board
import spark_versions as versions


class SparkVersions(unittest.TestCase):
    def test_every_direction_except_self(self):
        releases = ["4.2.0", "4.3.0", "4.4.0"]
        self.assertCountEqual(versions.pairs(releases), [
            (ref, runtime) for ref in releases for runtime in releases if ref != runtime
        ])
        self.assertEqual(versions.pairs(releases, runtime="4.4.0"),
                         [("4.2.0", "4.4.0"), ("4.3.0", "4.4.0")])
        self.assertEqual(versions.pairs(releases, "4.2.0", "4.2.0"), [])

    def test_new_reference_cannot_be_silently_omitted(self):
        bundled = sorted(p.parent.name for p in (versions.ROOT / "fixtures/references").glob("*/manifest.json"))
        self.assertEqual(board.VERSIONS, bundled)

    def setUp(self):
        self.ref = SimpleNamespace(version="4.2.0", fixtures={}, sql={"suites": []})
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name)

    def run_pair(self, exit_code, status):
        def run(command, **options):
            self.assertEqual(command[command.index("--spark-version") + 1], "4.2.0")
            self.assertEqual(command[command.index("--runtime") + 1], "4.3.0")
            self.assertIn("pyspark==4.3.0", command)
            options["stdout"].write(b"replacement")
            return subprocess.CompletedProcess(command, exit_code)

        actual = {str(i): "answer" for i, code in enumerate(status) if code != "P"}
        with patch.object(versions.subprocess, "run", run), \
                patch.object(versions.snapshot, "case_list", return_value=[("s", "q", 0, 0)] * len(status)), \
                patch.object(versions.snapshot, "score_report", return_value=(status, {}, actual)):
            return versions.run_pair(self.ref, "4.3.0", self.output)

    def test_mismatches_count_but_broken_runs_do_not_replace_a_report(self):
        self.assertEqual(self.run_pair(1, "PXET")[0]["status"], "PXET")
        path = self.output / "4.2.0" / "4.3.0" / "report.html"
        self.assertEqual(path.read_bytes(), b"replacement")
        path.write_bytes(b"previous")
        with self.assertRaises(subprocess.CalledProcessError):
            self.run_pair(2, "PPPP")
        for status in ("PRPP", "PWPP"):
            with self.assertRaises(ValueError):
                self.run_pair(1, status)
        self.assertEqual(path.read_bytes(), b"previous")

    def test_report_must_validate_even_when_process_succeeds(self):
        for data in (b"", b'<script id="report">{}'):
            def run(command, **options):
                options["stdout"].write(data)
                return subprocess.CompletedProcess(command, 0)

            with patch.object(versions.subprocess, "run", run), self.assertRaisesRegex(ValueError, "report"):
                versions.run_pair(self.ref, "4.3.0", self.output)
        self.assertFalse(list(self.output.rglob("report.html")))

    def test_check_compares_individual_answers_without_writing(self):
        self.ref.directory = self.output
        counts = dict(data=1, schema=1, rows=2, passed=1, total=2)
        record = dict(status="PV", actual={"1": "old answer"})
        path = versions.snapshot.spark_path(self.ref, "4.3.0")

        def invoke(flag):
            args = ["spark_versions.py", flag, "--reference", "4.2.0", "--runtime", "4.3.0"]
            with patch.object(sys, "argv", args), patch.object(board, "Reference", return_value=self.ref), \
                    patch.object(versions, "run_pair", return_value=(record, counts)), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                versions.main()

        with self.assertRaises(SystemExit):
            invoke("--check")
        self.assertFalse(path.exists())
        invoke("--update")
        invoke("--check")
        record["actual"]["1"] = "another wrong answer"
        with self.assertRaises(SystemExit):
            invoke("--check")
        self.assertEqual(board.load(path)["actual"]["1"], "old answer")

    def test_failed_second_pair_preserves_previous_snapshots(self):
        counts = dict(data=1, schema=1, rows=2, passed=1, total=2)
        results = [({"status": "PV"}, counts), ValueError("broken second run")]
        with patch.object(sys, "argv", ["spark_versions.py", "--update"]), \
                patch.object(versions, "run_pair", side_effect=results), \
                patch.object(Path, "write_text") as write, contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(ValueError, "broken second run"):
                versions.main()
        write.assert_not_called()
