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

    def test_share_the_leading_view_and_keep_statement_numbers(self):
        view = "CREATE TEMPORARY VIEW t AS SELECT 1"
        query = "SELECT 1 FROM t"
        source = f"--\n{view};\n{query};"
        golden = (
            HEADER + view + "\n-- !query schema\nstruct<>\n-- !query output\n"
            "\n\n\n-- !query\n" + query + "\n-- !query schema\nstruct<1:int>\n-- !query output\n1\n"
        )
        tables = {}
        for name in ["first", "second"]:
            case, = convert(name, source, golden, tables)
            self.assertEqual(case["id"], f"{name}.sql#2")
            self.assertEqual(case["sql"], query)
        self.assertEqual(tables, {"t": "SELECT 1"})

        for text, result, inputs in [
            (source, golden, {"t": "SELECT 2"}),
            (source, golden.replace("struct<>", "struct<i:int>"), {}),
            (source, golden.replace(view, "SELECT 1"), {}),
            (source.replace("SELECT 1;", "SELECT 2;"), golden, {}),
            (f"{query};\n{view};", golden, {}),
            (source.replace(view, "DROP VIEW t"), golden, {}),
            (source, golden, None),
        ]:
            with self.subTest(text=text, inputs=inputs), self.assertRaises(ValueError):
                list(convert("test", text, result, inputs))

    def test_error_class_is_required(self):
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
            for directory in ("inputs", "results"):
                (root / directory).mkdir()
            selection = root / "apache-files.txt"
            fixture = root / "apache.json"
            selection.write_text("one.sql\n", encoding="utf-8")
            files = {}
            for name, value, typ in [("one", "1", "int"), ("two", "2", "int"), ("bad", "3", "map<int,int>")]:
                source = f"SELECT {value};"
                golden = (HEADER + f"SELECT {value}\n-- !query schema\nstruct<c:{typ}>"
                          f"\n-- !query output\n{value}\n")
                (root / "inputs" / f"{name}.sql").write_text(source, encoding="utf-8")
                (root / "results" / f"{name}.sql.out").write_text(golden, encoding="utf-8")
                files[name + ".sql"] = {"group": "standalone", "blocks": 1, "expected_errors": 0,
                                        "sha256": source_digest(source, golden)}
            (root / "apache-inventory.json").write_text(json.dumps({"files": files}), encoding="utf-8")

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
            ("struct<a:array<string>>", "[x]"), ("struct<a:int>", "1\n2\t3"),
            ("struct<a:array<int>>", "[x]"), ("struct<a:void>", "x"), ("struct<a:string>", ""),
        ]:
            with self.subTest(schema=schema), self.assertRaises(ValueError):
                answer(schema, output)


if __name__ == "__main__":
    unittest.main()
