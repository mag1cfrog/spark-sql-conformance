"""Exercise the offline importer without a Spark installation or source tree."""

import unittest

from import_apache import HEADER, answer, convert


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
        for schema, output in [("struct<a:array<int>>", "[1]"), ("struct<a:int>", "1\n2")]:
            with self.subTest(schema=schema), self.assertRaises(ValueError):
                answer(schema, output)


if __name__ == "__main__":
    unittest.main()
