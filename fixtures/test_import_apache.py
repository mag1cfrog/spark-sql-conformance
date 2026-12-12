"""Exercise the offline importer without a Spark installation or source tree."""

import unittest

from import_apache import HEADER, answer, convert


class GoldenImport(unittest.TestCase):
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
