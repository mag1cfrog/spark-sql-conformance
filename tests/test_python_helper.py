"""Exercise the exact Python file exported by the installed CLI."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
CARGO = ["cargo", "run", "--locked", "--quiet", "--features", "arrow", "--"]
ARROW = importlib.util.find_spec("pyarrow") is not None


class PythonHelper(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        helper = subprocess.check_output(CARGO + ["--python-helper"], cwd=ROOT, timeout=180)
        (cls.root / "spark_sql_conformance.py").write_bytes(helper)

    def adapter(self, source):
        script = self.root / "engine.py"
        script.write_text("from spark_sql_conformance import run, SqlError, EngineError\n" + source,
                          encoding="utf-8")
        return [sys.executable, "-B", str(script)]

    def report(self, case, source, *, stream=False, inputs="sql", status=0, version=None):
        args = CARGO + ["run", "--case", case, "--format", "json", "--inputs", inputs]
        if version is not None:
            args += ["--spark-version", version]
        if stream:
            args += ["--stream-timeout-ms", "10000"]
        result = subprocess.run(args + ["--"] + self.adapter(source), cwd=ROOT,
                                capture_output=True, text=True, timeout=60,
                                env=dict(os.environ, SPARK_SQL_CONFORMANCE_STREAM=str(int(not stream))))
        self.assertEqual(result.returncode, status, result.stderr)
        return json.loads(result.stdout)

    def test_json_and_noisy_stdout_in_either_protocol(self):
        for stream in (False, True):
            report = self.report("scalar.math.hex/01", """
import atexit, os
def connect(ansi, timezone):
    assert timezone == 'UTC'
    atexit.register(print, "engine shutdown")
    atexit.register(os.write, 1, b"late native log")
    print("engine log")
    os.write(1, b'native log')
    return ansi

def execute(session, sql):
    assert sql == 'SELECT hex(17)'
    return {"types": ["string"], "rows": [["11"]]}

run(connect, None, execute)
""", stream=stream)
            self.assertEqual(report["summary"]["passed"], 2)

    def test_connect_can_request_the_reference_version_in_either_protocol(self):
        for version in ("4.2.0", "4.3.0"):
            for stream in (False, True):
                with self.subTest(version=version, stream=stream):
                    report = self.report("scalar.math.hex/01", f"""
def connect(ansi, timezone, *, spark_version):
    assert spark_version == {version!r}
    assert timezone == "UTC"
    return spark_version

def execute(session, sql):
    return {{"types": ["string"], "rows": [["11"]]}}

run(connect, None, execute, pass_spark_version=True)
""", version=version, stream=stream)
                    self.assertEqual(report["summary"]["passed"], 2)

    def test_structured_errors_and_types(self):
        report = self.report("try_aggregates.sql#11", """
class QueryError(Exception):
    def getCondition(self):
        return "DIVIDE_BY_ZERO"

def execute(session, sql):
    raise QueryError("engine message")

run(lambda a, tz: None, None, execute, sql_errors=QueryError)
""", stream=True)
        self.assertEqual(report["suites"][0]["sql_diagnostics"][0]["message"], "engine message")
        report = self.report("scalar.misc.raise_error/ordinary-01", """
def execute(session, sql):
    raise SqlError("problem", condition="USER_RAISED_EXCEPTION", types=["void"])

run(lambda a, tz: None, None, execute)
""")
        self.assertEqual(report["summary"]["passed"], 2)

    def test_empty_condition_never_falls_back_to_a_message(self):
        for stream in (False, True):
            report = self.report("try_aggregates.sql#11", """
def execute(session, sql):
    raise SqlError("[DIVIDE_BY_ZERO] unrelated", condition="")

run(lambda a, tz: None, None, execute)
""", stream=stream, status=2)
            self.assertNotIn("summary", report)
            self.assertIn("condition", report["error"])

    def test_lazy_input_rejection_only_blocks_the_current_case(self):
        rows, _ = self.batch("""
from spark_sql_conformance import InputError

def execute(db, sql):
    if sql == 'lazy':
        raise InputError("unsupported input type")
    return {"types":["string"],"rows":[["ok"]]}

run(lambda a, tz: {}, lambda db, name, sql: db.update({name: sql}), execute)
""", [(sql, True, [{"name": "t", "sql": "SELECT 1"}]) for sql in ("lazy", "other")])
        self.assertEqual(rows[0]["input_error"], "unsupported input type")
        self.assertIn("result", rows[1])

    def test_startup_failure_aborts_before_ready(self):
        report = self.report("scalar.math.hex/01", """
def connect(ansi, timezone):
    raise RuntimeError("unavailable")

run(connect, None, None)
""", stream=True, status=2)
        self.assertNotIn("summary", report)

    def batch(self, body, cases):
        request = {"timezone": "UTC", "tables": {}, "cases": [
            {"id": str(i), "sql": sql, "ansi": ansi, "views": views}
            for i, (sql, ansi, views) in enumerate(cases)
        ]}
        result = subprocess.run(self.adapter(body), input=json.dumps(request), timeout=30,
                                env=dict(os.environ, SPARK_SQL_CONFORMANCE_STREAM="0"),
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout), result.stderr.splitlines()

    def test_views_in_order_blocked_inputs_recovery_and_cleanup(self):
        v = [{"name": "a", "sql": "first"}, {"name": "b", "sql": "second"}]
        bad = [{"name": "x", "sql": "bad"}]
        rows, logs = self.batch("""
def connect(ansi, tz):
    print("open", ansi)
    return []

def register(db, name, sql):
    print(name, sql)
    if sql == 'bad':
        raise ValueError("rejected")
    db.append(name)

def execute(db, sql):
    if sql == 'panic':
        raise EngineError("fault")
    if sql == 'bug':
        raise RuntimeError("[DIVIDE_BY_ZERO] adapter bug")
    return {"types":["string"],"rows":[["".join(db)]]}

run(connect, register, execute, sql_errors=ValueError, close=lambda db: print("close"))
""", [("one", False, v), ("two", False, v), ("fail", False, bad), ("blocked", False, bad),
      ("panic", False, []), ("next", False, []), ("bug", True, []), ("ok", True, [])])
        self.assertEqual(logs.count("close"), 6)
        self.assertEqual(logs[:4], ["open False", "a first", "b second", "close"])
        self.assertEqual(logs.count("x bad"), 1)
        self.assertEqual([r["result"]["rows"] for r in rows[:2]], [[["ab"]], [["ab"]]])
        self.assertEqual([r["input_error"] for r in rows[2:4]], ["rejected"] * 2)
        self.assertIn("engine_error", rows[4])
        self.assertEqual(rows[5]["result"]["rows"], [[""]])
        self.assertIn("runner_error", rows[6])
        self.assertIn("result", rows[7])

    @unittest.skipUnless(ARROW, "needs PyArrow")
    def test_arrow_inputs_and_replies(self):
        report = self.report("partition_input", """
import pyarrow as pa
def register(db, name, table):
    assert isinstance(table, pa.Table)
    db[name] = table

def execute(db, sql):
    return db['customers'].sort_by('id')

run(lambda ansi, tz: {}, register, execute)
""", stream=True, inputs="arrow")
        self.assertEqual(report["summary"]["passed"], 2)

    @unittest.skipUnless(ARROW, "needs PyArrow")
    def test_invalid_times_are_engine_faults_and_exact_midnight_survives(self):
        rows, _ = self.batch("""
import pyarrow as pa
def execute(db, sql):
    return pa.record_batch([pa.array([None, int(sql)], type=pa.time64('us'))], names=['t'])

run(lambda ansi, tz: None, None, execute)
""", [(str(tick), True, []) for tick in (-1, 86400_000000, 86400_000001)])
        self.assertIn("engine_error", rows[0])
        self.assertIn("ipc_base64", rows[1]["result"])
        self.assertIn("engine_error", rows[2])


if __name__ == "__main__":
    unittest.main()
