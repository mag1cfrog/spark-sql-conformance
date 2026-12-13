"""Exercise the offline importer without a Spark installation or source tree."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from import_apache import HEADER, answer, convert, ordered, source_digest


class GoldenImport(unittest.TestCase):
    def test_keep_year_one_and_encode_only_binary_cells_as_base64(self):
        sql = "select to_timestamp('1', 'y')"
        golden = (
            HEADER + sql + "\n-- !query schema\nstruct<to_timestamp(1, y):timestamp>"
            "\n-- !query output\n0001-01-01 00:00:00\n"
        )
        case, = convert("test", f"--- heading ---\n{sql};", golden)
        self.assertEqual(case["result"]["rows"], [["0001-01-01 00:00:00"]])
        data = answer("struct<a:binary,b:string,c:binary,d:date,e:float>",
                      "1\t1\tNULL\t2017-12-12\t1.0")
        self.assertEqual(data["result"]["rows"], [["MQ==", "1", None, "2017-12-12", "1.0"]])
        with self.assertRaises(ValueError):
            answer("struct<b:binary>", "\ufffd")

    def test_keep_sql_and_escaped_column_names(self):
        sql = "SELECT 'a;b', ceil(1.5, 0)"
        golden = (
            HEADER + sql + "\n-- !query schema\n"
            "struct<a;b:string,ceil(1.5, 0):decimal(2,0)>\n-- !query output\na;b\t2\n"
        )
        case, = convert("test", sql + ";", golden)
        self.assertEqual((case["id"], case["sql"], case["ansi"]), ("test.sql#1", sql, True))
        self.assertEqual(case["result"]["rows"], [["a;b", "2"]])
        self.assertEqual(case["result"]["schema"][1]["type"], "decimal(2,0)")
        data = answer("struct<ilike(a\nb, a_b):boolean>", "NULL")
        self.assertEqual(data["result"]["rows"], [[None]])

    def test_views_are_ordered_local_inputs_and_never_scored(self):
        def cases(blocks):
            source = "\n".join(q + ";" for q, _ in blocks)
            golden = HEADER + "\n\n\n-- !query\n".join(
                q + "\n-- !query schema\n" + ("struct<>" if not out else "struct<i:int>")
                + "\n-- !query output\n" + out for q, out in blocks
            ) + "\n"
            return list(convert("views", source, golden))

        query = ("SELECT 1", "1")
        a = ("CREATE TEMP VIEW a(i) AS VALUES (1)", "")
        b = ("CREATE TEMPORARY VIEW b AS SELECT i FROM a", "")
        drop = ("DROP VIEW IF EXISTS b", "")
        first, both, last = cases([query, a, b, ("SELECT i FROM b", "1"), drop, query])
        self.assertNotIn("views", first)
        self.assertEqual(both["id"], "views.sql#4")
        self.assertEqual(both["sql"], "SELECT i FROM b")
        self.assertEqual(both["views"], [
            {"name": "a", "sql": "SELECT * FROM (VALUES (1)) AS sample(i)"},
            {"name": "b", "sql": "SELECT i FROM a"},
        ])
        self.assertEqual(last["views"], both["views"][:1])
        self.assertNotIn("views", cases([query])[0])
        with self.assertRaisesRegex(ValueError, "view changed"):
            cases([a, ("CREATE TEMP VIEW a AS SELECT 2", ""), query])
        with self.assertRaisesRegex(ValueError, "invalid view result"):
            cases([(a[0], "1"), query])

    def test_lossy_golden_text_preserves_actual_bytes_and_row_counts(self):
        for number, raw, expected in [(3, "i\ufffd\x1d", "abcd"), (4, "i\ufffd", "abc="),
                                      (16, "", "ICA="), (21, "\ufffd", "/w=="), (29, "\n\ufffd", "Crw=")]:
            case = answer("struct<x:binary>", raw, f"try-string-functions.sql#{number}")
            self.assertEqual(case["result"]["rows"], [[expected]])
        with self.assertRaisesRegex(ValueError, "binary literal"):
            answer("struct<x:binary>", "different", "try-string-functions.sql#16")
        for key, rows in [("random.sql#67", [[""]]), ("keywords.sql#2", [])]:
            self.assertEqual(answer("struct<x:string>", "", key)["result"]["rows"], rows)
        schema = "struct<keyword:string,reserved:boolean>"
        self.assertEqual(answer(schema, "NULL\tfalse", "keywords.sql#1")["result"]["rows"],
                         [["NULL", "false"]])
        self.assertEqual(answer(schema, "NULL\tfalse", "other.sql#1")["result"]["rows"],
                         [[None, "false"]])
        self.assertEqual(answer("struct<x:string>", "<tag/>", "xml-functions.sql#1")["result"]["rows"],
                         [["<tag/>\n"]])

    def test_rich_types_preserve_nested_names_and_golden_text(self):
        schema = "struct<cast(x, y):struct<x:array<struct<a:int>>,m:map<int,string>>,n:interval day to second>"
        text = '{"x":[{"a":1}],"m":{1:"x"}}\t1 00:00:00.000000000'
        result = answer(schema, text)["result"]
        self.assertEqual(result["schema"], [
            {"name": "cast(x, y)", "type": "struct<x:array<struct<a:int>>,m:map<int,string>>"},
            {"name": "n", "type": "interval day to second"},
        ])
        self.assertEqual(result["rows"], [text.split("\t")])

    def test_error_class_is_required(self):
        self.assertEqual(answer("struct<>", "java.lang.ArithmeticException\nOverflow"),
                         {"error": "java.lang.ArithmeticException"})
        message = 'org.apache.spark.SparkRuntimeException\n{"errorClass":"INVALID_INDEX_OF_ZERO"}'
        self.assertEqual(answer("struct<>", message), {"error": "INVALID_INDEX_OF_ZERO"})
        with self.assertRaises(ValueError):
            answer("struct<>", "org.apache.spark.SparkRuntimeException\n{}")

    def test_multiline_queries_keep_empty_and_duplicate_rows(self):
        sql = "WITH t AS (\n  SELECT 'a;b' AS c\n)\nSELECT 1 FROM t"
        source = f"--ONLY_IF spark\n{sql};\n-- comment\nVALUES (1), (1);"
        golden = (HEADER + sql + "\n-- !query schema\nstruct<1:int>\n-- !query output\n"
                  "\n\n\n-- !query\nVALUES (1), (1)\n-- !query schema\nstruct<col1:int>"
                  "\n-- !query output\n1\n1\n")
        first, second = convert("nested", source, golden)
        self.assertEqual(first["sql"], sql)
        self.assertEqual(first["result"]["rows"], [])
        self.assertEqual(second["id"], "nested.sql#2")
        self.assertEqual(second["result"]["rows"], [["1"], ["1"]])
        self.assertTrue(second["unordered"])
        with self.assertRaisesRegex(ValueError, "nested.sql#2"):
            list(convert("nested", source.replace("(1),", "(2),"), golden))

    def test_only_outer_order_by_requires_row_order(self):
        sql = ("SELECT rank() OVER (ORDER BY x), 'order by', `order by`"
               " FROM (SELECT * FROM t ORDER BY x) -- ORDER BY x\n")
        self.assertFalse(ordered(sql))
        self.assertTrue(ordered(sql + "ORDER /* key */ BY x"))
        query = "SELECT * FROM VALUES 1, 2 ORDER BY 1 DESC"
        golden = HEADER + query + "\n-- !query schema\nstruct<c:int>\n-- !query output\n2\n1\n"
        case, = convert("sorted", query + ";", golden)
        self.assertFalse(case.get("unordered", False))
        self.assertEqual(case["result"]["rows"], [["2"], ["1"]])

    def test_array_element_order_and_nulls(self):
        result = answer("struct<i:array<int>,t:array<timestamp>,n:void>",
                        "[2,null,-1]\t[1991-12-06 01:00:00.1,null]\tNULL\n[]\tNULL\tNULL")["result"]
        self.assertEqual(result["rows"], [
            ["[2,null,-1]", '["1991-12-06 01:00:00.100000",null]', None],
            ["[]", None, None],
        ])

    def test_add_is_repeatable_and_rejects_a_partial_batch_before_writing(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            script = root / "import_apache.py"
            shutil.copyfile(Path(__file__).with_name(script.name), script)
            shutil.copyfile(Path(__file__).with_name("apache_golden.py"), root / "apache_golden.py")
            for directory in ("inputs", "results"):
                (root / directory).mkdir()
            output = root / "references" / "4.2.0"
            output.mkdir(parents=True)
            selection = output / "apache-files.txt"
            fixture = output / "apache.json"
            selection.write_text("one.sql\n", encoding="utf-8")
            files = {}
            for name, value, typ in [("one", "1", "int"), ("two", "2", "int"), ("bad", "3", "unknown")]:
                source = f"SELECT {value};"
                golden = (HEADER + f"SELECT {value}\n-- !query schema\nstruct<c:{typ}>"
                          f"\n-- !query output\n{value}\n")
                (root / "inputs" / f"{name}.sql").write_text(source, encoding="utf-8")
                (root / "results" / f"{name}.sql.out").write_text(golden, encoding="utf-8")
                files[name + ".sql"] = {"group": "standalone", "blocks": 1, "expected_errors": 0,
                                        "sha256": source_digest(source, golden)}
            (output / "apache-inventory.json").write_text(json.dumps({"files": files}), encoding="utf-8")

            def run(*args, code=0):
                p = subprocess.run([sys.executable, "-B", script, root, *args], capture_output=True, text=True)
                self.assertEqual(p.returncode, code, p.stderr)
                return p.stderr

            run()
            original = fixture.read_bytes()
            self.assertIn("bad.sql#1", run("--add", "two.sql", "bad.sql", code=2))
            self.assertEqual(selection.read_text(encoding="utf-8"), "one.sql\n")
            self.assertEqual(fixture.read_bytes(), original)
            run("--add", "two.sql", "two.sql")
            self.assertEqual(selection.read_text(encoding="utf-8"), "one.sql\ntwo.sql\n")
            both = fixture.read_bytes()
            self.assertEqual([c["id"] for c in json.loads(both)["cases"]], ["one.sql#1", "two.sql#1"])
            run("--add", "two.sql")
            run("--check")
            self.assertIn("bad.sql#1", run("--all-eligible", code=2))
            self.assertEqual(fixture.read_bytes(), both)
            (root / "inputs/two.sql").write_text("SELECT 3;", encoding="utf-8")
            self.assertIn("differs", run("--check", code=2))

    def test_reject_unsupported_or_mismatched_files(self):
        golden = HEADER + "SELECT 1\n-- !query schema\nstruct<1:int>\n-- !query output\n1\n"
        for source in [
            "--SET spark.sql.ansi.enabled=false\nSELECT 1;",
            "--IMPORT other.sql\nSELECT 1;",
            "CREATE TABLE t(i INT);",
            "SELECT 2;",
            "SELECT 1;\nSELECT 2;",
        ]:
            with self.subTest(source=source), self.assertRaises(ValueError):
                list(convert("test", source, golden))
        for schema, output in [
            ("struct<a:array<string>", "[x]"), ("struct<a:int>", "1\n2\t3"),
            ("struct<a:array<int>>", "[x]"), ("struct<a:void>", "x"), ("struct<a:string>", ""),
        ]:
            with self.subTest(schema=schema), self.assertRaises(ValueError):
                answer(schema, output)


if __name__ == "__main__":
    unittest.main()
