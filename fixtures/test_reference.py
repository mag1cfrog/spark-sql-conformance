"""Exercise the maintenance commands without downloading Spark or starting Java."""

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import apache_inventory
import import_apache
import reference
import reference_diff


class ReferenceTests(unittest.TestCase):
    def test_new_release_rejects_clean_sparse_checkout_missing_a_golden_pair(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            root = repo / reference.SQL_TESTS
            for name in ("inputs/x.sql", "results/x.sql.out", "inputs/ignored.sql"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()

            def git(*args):
                return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()

            git("init", "-q")
            git("add", ".")
            git("-c", "user.name=Test", "-c", "user.email=test@example.org",
                "-c", "commit.gpgsign=false", "commit", "-qm", "test: seed Spark sources")
            git("tag", "v9.9.9")
            self.assertEqual(reference.spark_sources("9.9.9", repo), (root, git("rev-parse", "HEAD")))
            git("sparse-checkout", "set", "--no-cone", f"/{reference.SQL_TESTS}/inputs/ignored.sql")
            self.assertEqual(git("status", "--porcelain"), "")
            with self.assertRaisesRegex(ValueError, "incomplete.*x.sql"):
                reference.spark_sources("9.9.9", repo)

    def test_ci_discovers_every_release_with_exact_sources_and_complete_goldens(self):
        dirs = {p.name for p in reference.REFERENCES.iterdir() if p.is_dir()}
        self.assertEqual(dirs, set(reference.REVISIONS))
        for version, revision in reference.REVISIONS.items():
            with self.subTest(version=version):
                directory, _, suites, manifest = reference.read_reference(version)
                self.assertEqual(manifest["spark_revision"], revision)
                self.assertEqual(manifest["pyarrow"], reference.PYARROW)
                snapshot = reference.load(directory / "apache-inventory.json")
                apache_inventory.validate_snapshot(snapshot)
                files = (directory / "apache-files.txt").read_text(encoding="utf-8").splitlines()
                selection = [f.removesuffix(".sql") for f in files]
                data = apache_inventory.report(snapshot, suites["apache"], selection)
                self.assertEqual(data["counts"]["pending"]["files"], 0)

    def test_verify_uses_the_public_cli_only_for_bundled_releases(self):
        version = "4.3.0"
        with tempfile.TemporaryDirectory() as tmp:
            candidate = Path(tmp)
            for f in [*reference.FILES, "manifest.json"]:
                (candidate / f).write_bytes((reference.REFERENCES / version / f).read_bytes())
            with (patch.object(reference, "spark_sources", return_value=(None, reference.REVISIONS[version])),
                  patch.object(reference, "golden_files", return_value={}) as golden,
                  patch.object(reference.subprocess, "run") as run):
                reference.verify(version, None)
                argv = run.call_args.args[0]
                self.assertEqual(argv[argv.index("--") + 1:],
                                 ["reference", "--spark-version", version, "--profile", "full", "--format", "json"])
                reference.verify(tmp, None)
                self.assertIn("verify_reference", run.call_args.args[0])
                self.assertIn(candidate.resolve(), run.call_args.args[0])
                run.reset_mock()
                golden.return_value = {"apache-files.txt": "more.sql\n"}
                with self.assertRaisesRegex(ValueError, "apache-files.txt differs"):
                    reference.verify(version, None)
                run.assert_not_called()

    def test_sources_reproduce_inputs_without_answers(self):
        for version in reference.REVISIONS:
            for name in ("registered", "documented", "regressions"):
                with self.subTest(version=version, suite=name):
                    req, unordered = reference.inputs(name, version)
                    path = reference.REFERENCES / version / (reference.SUITES[name] + ".json")
                    saved = reference.load(path)
                    self.assertEqual(req["spark_version"], version)
                    self.assertEqual(req["tables"], saved["tables"])
                    self.assertEqual(req["cases"], [{k: c[k] for k in ("id", "ansi", "sql")}
                                                    for c in saved["cases"]])
                    replies = []
                    for c in saved["cases"]:
                        self.assertIs(c.get("unordered", False), c["id"] in unordered)
                        obs = {k: c[k] for k in ("id", "ansi", "result", "error", "types") if k in c}
                        if name == "registered":
                            obs["result"] = {k: c[k] for k in ("schema", "rows")}
                        replies.append(obs)
                    data = reference.capture_rows(req, unordered, json.dumps(replies))
                    self.assertEqual(data.encode(), path.read_bytes())

    def test_new_spark_error_is_recorded_without_matching_the_old_condition(self):
        req, unordered = reference.inputs("regressions", "4.4.0")
        first = next(q for q in req["cases"] if q["id"] in unordered)
        req["cases"] = [first]
        row = dict(id=first["id"], ansi=first["ansi"], error="NEW_ERROR")
        out = json.loads(reference.capture_rows(req, unordered, json.dumps([row])))
        self.assertEqual(out["spark_version"], "4.4.0")
        self.assertEqual(out["cases"], [dict(first, unordered=True, error="NEW_ERROR")])
        for invalid in [[], [row, row], [dict(row, id="other")], [dict(row, result={})]]:
            with self.assertRaises(ValueError):
                reference.capture_rows(req, unordered, json.dumps(invalid))

    def test_protect_existing_snapshots_and_discard_failed_recordings(self):
        for invalid in ("latest", "4.3", "../4.3.0", "4.3.0+dev"):
            with self.assertRaises(ValueError):
                reference.capture(invalid, None, None)
        with self.assertRaisesRegex(ValueError, "outside"):
            reference.capture("4.3.0", None, reference.REFERENCES / "new")
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "trial"

            def fail(directory, *args):
                (directory / "partial").touch()
                raise ValueError("capture failed")

            with patch.object(reference, "build", side_effect=fail):
                with self.assertRaisesRegex(ValueError, "capture failed"):
                    reference.capture("4.3.0", None, output)
            self.assertEqual(list(Path(tmp).iterdir()), [])
            with patch.object(reference, "build") as build, redirect_stdout(io.StringIO()):
                reference.capture("4.3.0", None, output)
                self.assertTrue(output.is_dir())
                with self.assertRaisesRegex(ValueError, "already exists"):
                    reference.capture("4.3.0", None, output)
                build.assert_called_once()

    def test_detect_corrupt_or_mixed_references_before_execution(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            for f in reference.FILES:
                (path / f).write_text("{}", encoding="utf-8")
            manifest = {"spark_version": "4.3.0", "sha256": reference.digests(path)}
            (path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            (path / "apache.json").write_text("changed", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "hashes differ"):
                reference.verify(tmp, None)
            for name in reference.SUITES.values():
                version = "4.2.0" if name == "apache" else "4.3.0"
                case = {"id": "q", "ansi": False, "sql": "SELECT 1", "result": {}}
                data = dict(spark_version=version, timezone="UTC", tables={}, cases=[case])
                (path / f"{name}.json").write_text(json.dumps(data), encoding="utf-8")
            manifest["sha256"] = reference.digests(path)
            (path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "different Spark session"):
                reference.verify(tmp, None)

    def test_clock_samples_require_valid_live_values_even_at_midnight(self):
        old = reference.REFERENCES / "4.2.0" / "documented.json"
        c = next(q for q in reference.load(old)["cases"] if q["id"] == "scalar.datetime.current_time/04")
        req = {"cases": [c]}
        reply = dict(id=c["id"], ansi=c["ansi"], result={"types": ["time(3)"], "rows": [["00:00:00"]]},
                     window_us=[86_399_999_999, 86_400_000_005])
        payload = json.dumps([reply])
        kept, = json.loads(reference.keep_clock_samples(req, payload, old))
        self.assertEqual(kept["result"], c["result"])
        self.assertEqual(kept["window_us"], reply["window_us"])
        for bad in ["00:00:01", "00:00:00.000001"]:
            reply["result"]["rows"] = [[bad]]
            with self.assertRaisesRegex(ValueError, "clock"):
                reference.keep_clock_samples(req, json.dumps([reply]), old)
        self.assertTrue(reference.valid_clock({"types": ["long"], "rows": [[1]]}, [999999, 1000001]))
        self.assertFalse(reference.valid_clock({"types": ["long"], "rows": [[3]]}, [999999, 1000001]))

    def test_read_only_boundary_is_bound_to_both_files_and_stops_at_ddl(self):
        statements = [
            ("SELECT 1", "struct<c:int>", "1"),
            ("CREATE TABLE q(c INT)", "struct<>", ""),
            ("SELECT * FROM q", "struct<c:int>", "2"),
        ]
        src = "".join(f"{q};\n" for q, _, _ in statements)
        out = import_apache.HEADER + "\n\n\n-- !query\n".join(
            f"{q}\n-- !query schema\n{schema}\n-- !query output\n{value}" for q, schema, value in statements
        ) + "\n"
        key = ("x.sql", import_apache.source_digest(src, out))
        with patch.dict(import_apache.READ_ONLY_PREFIX, {key: 1}):
            row = apache_inventory.inspect_file("x.sql", src, out)
            self.assertEqual(row["blocks"], 3)
            self.assertEqual(row["read_only_blocks"], 1)
            cases = list(import_apache.convert("x", src, out))
            self.assertEqual([c["id"] for c in cases], ["x.sql#1"])
            fixture = dict(spark_version="4.3.0", timezone="UTC", source_sha256={"x": key[1]}, cases=cases)
            snapshot = dict(spark_version="4.3.0", files={"x.sql": row}, without_default_golden={})
            counts = apache_inventory.report(snapshot, fixture, ("x",))["counts"]
            self.assertEqual(counts["deferred"]["golden_blocks"], 2)
            self.assertEqual(counts["imported"]["queries"], 1)
            for a, b in [(src + "\n", out), (src, out.replace("output\n2", "output\n3"))]:
                self.assertEqual(apache_inventory.inspect_file("x.sql", a, b)["group"], "commands")
                with self.assertRaisesRegex(ValueError, "read-only"):
                    list(import_apache.convert("x", a, b))
            row["read_only_blocks"] = 2
            with self.assertRaisesRegex(ValueError, "boundary"):
                apache_inventory.report(snapshot, fixture, ("x",))


class Differences(unittest.TestCase):
    @staticmethod
    def case(ident, sql, *values, **fields):
        return dict(id=ident, sql=sql, ansi=True, result={"rows": [[x] for x in values]}, **fields)

    def compare(self, before, after):
        return reference_diff.compare_suite("apache", dict(cases=before, tables={}),
                                            dict(cases=after, tables={}), set())

    def test_match_inputs_even_if_an_id_changes_and_keep_repeated_sql(self):
        a = self.case("q#1", "SELECT 1", "1")
        b = self.case("q#2", "SELECT 1", "2")
        c = self.case("q#3", "SELECT 1", "3")
        d = self.case("q#1", "SELECT 2", "2")
        r = self.compare([a, b], [d, c, b])
        self.assertEqual(r["counts"], dict(unchanged=1, added=1, changed=1, removed=0))
        self.assertEqual(r["reused_ids"][0]["id"], "q#1")
        self.assertEqual(r["changes"][0]["before"]["id"], "q#1")
        self.assertEqual(r["changes"][0]["after"]["id"], "q#3")
        self.assertEqual(self.compare([a, b], [b])["counts"]["removed"], 1)

    def test_ansi_views_and_order_are_significant(self):
        a = self.case("q", "SELECT * FROM v", "1", "2", unordered=True)
        b = dict(a, result={"rows": [["2"], ["1"]]})
        self.assertEqual(self.compare([a], [b])["counts"]["unchanged"], 1)
        changed = self.compare([a], [dict(b, unordered=False)])
        self.assertEqual(changed["counts"]["changed"], 1)
        self.assertTrue(changed["changes"][0]["before"]["unordered"])
        self.assertFalse(changed["changes"][0]["after"]["unordered"])
        for other in (dict(a, ansi=False), dict(a, views=[{"name": "v", "sql": "SELECT 1"}])):
            self.assertEqual(self.compare([a], [other])["counts"], dict(unchanged=0, added=1, changed=0, removed=1))

    def test_documented_changes_report_the_ordering_used_for_comparison(self):
        def suite(*rows):
            return dict(cases=[self.case("q", "SELECT v", *rows)], tables={})

        old = suite("1", "2")
        reordered = reference_diff.compare_suite("documented", old, suite("2", "1"), set())
        self.assertEqual(reordered["counts"]["unchanged"], 1)
        changed = reference_diff.compare_suite("documented", old, suite("2", "3"), set())
        change, = changed["changes"]
        self.assertTrue(change["before"]["unordered"])
        self.assertTrue(change["after"]["unordered"])


if __name__ == "__main__":
    unittest.main()
