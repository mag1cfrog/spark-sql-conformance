"""Check the release inventory without downloading Spark or starting a JVM."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import apache_inventory as inventory


def golden(*blocks):
    return "\n\n\n".join(
        f"-- !query\n{query}\n-- !query schema\n{schema}\n-- !query output\n{output}"
        for query, schema, output in blocks
    ) + "\n"


class Inventory(unittest.TestCase):
    def test_packaged_inventory_and_release_gate(self):
        snapshot = json.loads(inventory.MANIFEST.read_text(encoding="utf-8"))
        self.assertEqual(inventory.render(snapshot), inventory.MANIFEST.read_text(encoding="utf-8"))
        result = subprocess.run(
            [sys.executable, "-B", inventory.__file__, "--format", "json", "--require-complete"],
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(result.stdout)
        # Once 0.1 is complete, removing even one entire file must fail CI.
        self.assertEqual((data["eligible_files"], data["eligible_queries"]), (107, 6085))
        self.assertEqual((data["default_files"], data["golden_blocks"]), (349, 19284))
        self.assertEqual(data["java21_variants"], 7)
        self.assertEqual(data["without_default_golden"], ["ignored.sql"])
        self.assertEqual(data["counts"]["pending"]["files"], 0)
        self.assertEqual(data["counts"]["imported"], {
            "files": 107, "golden_blocks": 6243, "queries": 6085,
            "expected_rows": 4264, "expected_errors": 1821,
        })
        self.assertEqual(sum(data["deferred_by_reason"].values()), 242)
        for f in data["files"]:
            self.assertIn(f["group"], data["reasons"])
        del snapshot["files"]["limit.sql"]
        with self.assertRaisesRegex(ValueError, "incomplete"):
            inventory.validate_snapshot(snapshot)

    def test_classification_uses_the_whole_file(self):
        view = "CREATE TEMP VIEW T AS SELECT 1"
        read = "WITH c AS (SELECT * FROM t)\nSELECT * FROM c"
        for source, queries, group in [
            ("--ONLY_IF spark", [read], "standalone"),
            ("--CONFIG_DIM1 key=value", [read], "configuration"),
            ("--IMPORT other.sql", [read], "import"),
            ("", [read, "SET key=value"], "configuration"),
            ("", [read, "INSERT INTO t SELECT 1"], "commands"),
            ("", [view, read, "CREATE OR REPLACE TEMP VIEW t AS SELECT 2"], "view_changes"),
            ("", ["CREATE TEMP VIEW t USING parquet", read], "commands"),
            ("", [read, "DROP VIEW other"], "commands"),
        ]:
            with self.subTest(source=source, queries=queries):
                self.assertEqual(inventory.classify("x.sql", source, queries), (group, []))
        self.assertEqual(inventory.classify("limit.sql", "", ["SELECT * FROM testdata"])[0],
                         "shared_tables")

    def test_time_support_and_session_time_zone_are_separate(self):
        files = json.loads(inventory.MANIFEST.read_text(encoding="utf-8"))["files"]
        for path, setup in [("time.sql", [1, 2, 3]), ("typeCoercion/native/implicitTypeCasts.sql", [1])]:
            with self.subTest(path=path):
                self.assertEqual(files[path]["group"], "static_inputs")
                self.assertEqual(files[path]["setup"], setup)
                self.assertNotIn(path, inventory.DEPENDENCIES)
        self.assertEqual(files["timestamp.sql"]["group"], "time_zone")
        self.assertEqual(inventory.classify("timestamp.sql", "", ["SELECT timestamp_seconds(0)"]),
                         ("time_zone", []))

    def test_unhandled_shapes_and_jvm_exceptions_stay_in_scope(self):
        text = golden(
            ("SELECT\n  1", "struct<c:int>", "1\n1"),
            ("SELECT 1 WHERE false", "struct<c:int>", ""),
            ("SELECT bad", "struct<>", 'org.apache.spark.Exception\n{"errorClass":"BAD"}'),
            ("SELECT overflow", "struct<>", "java.lang.ArithmeticException\nlong overflow"),
        )
        row = inventory.inspect_file("x.sql", "", text)
        self.assertEqual((row["group"], row["blocks"], row["expected_errors"]), ("standalone", 4, 2))
        self.assertEqual(row["without_condition"], [4])
        with self.assertRaisesRegex(ValueError, "malformed"):
            inventory.inspect_file("x.sql", "", text.replace("-- !query schema", "-- missing", 1))

    def test_a_partial_import_cannot_change_progress(self):
        text = golden(
            ("CREATE TEMPORARY VIEW t AS SELECT 1", "struct<>", ""),
            ("SELECT * FROM t", "struct<c:int>", "1"),
            ("SELECT bad", "struct<>", 'org.apache.spark.Exception\n{"errorClass":"BAD"}'),
            ("DROP VIEW t", "struct<>", ""),
        )
        row = inventory.inspect_file("x.sql", "", text)
        self.assertEqual(row["setup"], [1, 4])
        snapshot = {"spark_version": inventory.VERSION, "files": {"x.sql": row},
                    "without_default_golden": {}}
        fixture = {"spark_version": inventory.VERSION, "timezone": "UTC", "cases": [], "source_sha256": {}}
        pending = inventory.report(snapshot, fixture, ())
        self.assertEqual(pending["progress_percent"], 0)
        self.assertEqual(pending["counts"]["pending"]["queries"], 2)
        fixture["source_sha256"]["x"] = row["sha256"]
        fixture["cases"].append({"id": "x.sql#2", "ansi": True, "result": {}})
        with self.assertRaisesRegex(ValueError, "scored blocks"):
            inventory.report(snapshot, fixture, ("x",))
        fixture["cases"].append({"id": "x.sql#3", "ansi": True, "error": "BAD"})
        done = inventory.report(snapshot, fixture, ("x",))
        self.assertEqual(done["progress_percent"], 100)
        self.assertEqual(done["counts"]["imported"]["expected_rows"], 1)
        self.assertEqual(done["counts"]["imported"]["expected_errors"], 1)
        for key, bad in [("id", "x.sql#1"), ("id", "x.sql#2"), ("ansi", False)]:
            original = fixture["cases"][1][key]
            fixture["cases"][1][key] = bad
            with self.assertRaisesRegex(ValueError, "scored blocks"):
                inventory.report(snapshot, fixture, ("x",))
            fixture["cases"][1][key] = original
        fixture["source_sha256"]["x"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "source mismatch"):
            inventory.report(snapshot, fixture, ("x",))

    def test_alternate_jdk_golden_is_not_an_extra_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for folder in ("inputs", "results"):
                (root / folder).mkdir()
            (root / "inputs/ignored.sql").write_text("-- ignored", encoding="utf-8")
            (root / "inputs/x.sql").write_text("SELECT 1;", encoding="utf-8")
            out = "-- Automatically generated by SQLQueryTestSuite\n" + golden(("SELECT 1", "struct<1:int>", "1"))
            (root / "results/x.sql.out").write_text(out, encoding="utf-8")
            variant = root / "results/x.sql.out.java21"
            variant.write_text(out.removesuffix("1\n") + "2\n", encoding="utf-8")
            first = inventory.scan(root)
            self.assertEqual(list(first["files"]), ["x.sql"])
            self.assertIn("java21_sha256", first["files"]["x.sql"])
            fixture = json.loads(inventory.export(root, ("x",), first["files"]))
            self.assertEqual(fixture["cases"][0]["result"]["rows"], [["2"]])
            inventory.report(first, fixture, ("x",))
            del fixture["java21_sha256"]
            with self.assertRaisesRegex(ValueError, "Java 21"):
                inventory.report(first, fixture, ("x",))
            variant.write_text(out + "\n", encoding="utf-8")
            self.assertNotEqual(first, inventory.scan(root))
            with self.assertRaisesRegex(ValueError, "unreviewed Java 21"):
                inventory.export(root, ("x",), first["files"])
            (root / "results/x.sql.out").unlink()
            with self.assertRaisesRegex(ValueError, "paired"):
                inventory.scan(root)


if __name__ == "__main__":
    unittest.main()
