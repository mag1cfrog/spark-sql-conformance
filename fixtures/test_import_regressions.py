"""Verify regression coverage and fixture generation without a JVM."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import import_regressions as capture


class Regressions(unittest.TestCase):
    def test_checked_in_cases(self):
        path = capture.REFERENCE / "regressions.json"
        cases = json.loads(path.read_text())["cases"]
        self.assertEqual(len(cases), 784)
        self.assertEqual(sum("error" in q for q in cases), 159)
        identities = {(q["id"], q["ansi"]) for q in cases}
        queries = {(q["sql"], q["ansi"]) for q in cases}
        self.assertEqual(len(identities), len(cases))
        self.assertEqual(len(queries), len(cases))
        by_mode = [{(q["id"], q["sql"]) for q in cases if q["ansi"] is flag}
                   for flag in (False, True)]
        self.assertEqual(by_mode[0], by_mode[1])
        self.assertEqual(len({key.split("/")[0] for key, _ in by_mode[0]}), 14)
        for name in ("documented", "apache"):
            previous = json.loads((capture.REFERENCE / f"{name}.json").read_text())
            self.assertTrue(queries.isdisjoint(
                (q["sql"], q["ansi"]) for q in previous["cases"] if not q.get("views")))

    def test_both_formats_order_and_duplicate_sql(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, source in [
                ("function-resolution", {"x": "SELECT 123456 AS sample"}),
                ("sail-regressions", [{"id": "x", "sql": "SELECT 123456 AS sample", "ordered": True},
                                      {"id": "y", "sql": "SELECT 987654 AS sample", "ordered": False}]),
            ]:
                directory = root / name
                directory.mkdir()
                (directory / "test.sql.json").write_text(json.dumps(source))
                ids = list(source) if isinstance(source, dict) else [q["id"] for q in source]
                cases = [{"id": key, "ansi": flag} for key in ids for flag in (True, False)]
                ref = directory / "test.spark.json"
                reference = dict(spark_version="4.2.0", timezone="UTC", cases=cases)
                ref.write_text(json.dumps(reference))
            cases, expected = capture.selection(root)
            self.assertEqual([q.get("unordered", False) for q in cases], [False, True] * 2)
            self.assertEqual(len(expected), 4)
            reference["cases"].pop()
            ref.write_text(json.dumps(reference))
            with self.assertRaisesRegex(ValueError, "Missing reference"):
                capture.selection(root)

    def test_requires_the_recorded_error_and_identity(self):
        case = dict(id="test", ansi=True, sql="SELECT 1 / 0")
        expected = {("test", True): "DIVIDE_BY_ZERO"}
        for reply in (dict(id="test", ansi=False, error="DIVIDE_BY_ZERO"),
                      dict(id="test", ansi=True, error="OTHER"),
                      dict(id="test", ansi=True, result={})):
            with self.assertRaises(ValueError):
                capture.render([case], expected, [reply])
