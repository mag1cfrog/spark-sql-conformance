"""Test the CLI's stdin, stdout and exit codes with a Python child."""

import base64
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "fixtures" / "references" / "4.2.0"


def apache_counts():
    fixtures = REFERENCE
    files = (fixtures / "apache-files.txt").read_text(encoding="utf-8").splitlines()
    inventory = json.loads((fixtures / "apache-inventory.json").read_text(encoding="utf-8"))["files"]
    queries = sum(inventory[f]["blocks"] - len(inventory[f].get("setup", [])) for f in files)
    errors = sum(inventory[f]["expected_errors"] for f in files)
    return queries - errors, errors


def customers_ipc(batch):
    tables = batch.get("arrow_inputs")
    if tables is None:
        tables = json.loads((REFERENCE / "arrow-inputs.json").read_text())
    return next(t["ipc_base64"] for group in tables.values() for t in group
                if t["name"] == "customers")


def adapter(mode):
    if mode.startswith("stream_incomplete:"):
        marker = Path(mode.split(":", 1)[1])
        if not marker.exists():
            # A large request cannot fit in the pipe before this close.
            marker.touch()
            os.close(0)
            print('{"ready":true}', flush=True)
            time.sleep(15)
            return
        print("unexpected restart", file=sys.stderr)
    batch = json.load(sys.stdin)
    if mode.startswith("version="):
        assert batch["spark_version"] == mode.split("=")[1]
    # Option-like arguments after the program must reach the child unchanged.
    assert sys.argv[3:] == ["--suite", "child argument"]
    if mode == "arrow" or batch.get("input_mode") == "arrow":
        assert batch["input_mode"] == "arrow" and not batch["tables"]
        assert set(batch["arrow_inputs"]) == {q["input_id"] for q in batch["cases"]}
        for tables in batch["arrow_inputs"].values():
            assert [t["name"] for t in tables] == ["active", "customers"]
            for table in tables:
                assert set(table) == {"name", "ipc_base64"}
                assert base64.b64decode(table["ipc_base64"], validate=True).startswith(b"\xff" * 4)
    for q in batch["cases"]:
        if batch.get("input_mode") == "arrow":
            assert set(q) == {"id", "sql", "ansi", "input_id"}
            continue
        assert set(q) - {"views"} == {"id", "sql", "ansi"}
        if "views" in q:
            assert batch["suite"] == "apache" and q["views"]
            assert all(set(v) == {"name", "sql"} for v in q["views"])
    if mode.startswith(("failure:", "stream_failure:")):
        case, = batch["cases"]
        reply = {"id": case["id"], "ansi": case["ansi"], **json.loads(mode.split(":", 1)[1])}
        if mode.startswith("stream_"):
            print(json.dumps({"ready": True}), flush=True)
            print(json.dumps(reply))
        else:
            print(json.dumps([reply]))
        return
    if mode.removeprefix("stream_") in ("variant_precision", "variant_duplicate"):
        # Keep the decimal token out of Python's binary float conversion.
        case, = batch["cases"]
        reply = {"id": case["id"], "ansi": case["ansi"],
                 "result": {"names": ["price"], "types": ["variant"], "rows": [["price_token"]]}}
        reply = json.dumps(reply)
        if mode.endswith("variant_duplicate"):
            reply = '{"result":{"names":["price"],"types":["variant"],"rows":[[0]]},' + reply[1:]
            reply = reply.replace('"price_token"', "6.12")
        else:
            reply = reply.replace('"price_token"', "6.12000000000000001")
        if mode.startswith("stream_"):
            print(json.dumps({"ready": True}), flush=True)
            print(reply)
        else:
            print("[" + reply + "]")
        return
    if mode.startswith("stream_"):
        if mode == "stream_startup_exit":
            sys.exit(9)
        if mode == "stream_startup_hang":
            time.sleep(15)
        if mode == "stream_duplicate_ready":
            print('{"ready":false,"ready":true}', flush=True)
        else:
            print(json.dumps({"ready": True}), flush=True)
        if mode == "stream_cancel":
            # Both processes keep the CLI's stderr open until stopped.
            subprocess.Popen([sys.executable, "-c", "import time; time.sleep(15)"])
            print(os.getpid(), file=sys.stderr, flush=True)
            time.sleep(15)
            return
        if mode == "stream_ipc_corrupt":
            for case in batch["cases"]:
                data = customers_ipc(batch) if case["ansi"] else "!"
                print(json.dumps({"id": case["id"], "ansi": case["ansi"],
                                  "result": {"ipc_base64": data}}), flush=True)
            return
        if mode == "stream_ipc_stall":
            print("started", len(batch["cases"]), file=sys.stderr, flush=True)
            if len(batch["cases"]) == 24:
                case = batch["cases"][0]
                print(json.dumps({"id": case["id"], "ansi": case["ansi"],
                                  "result": {"ipc_base64": customers_ipc(batch)}}), flush=True)
                time.sleep(15)
                return
        if mode == "stream_resume":
            print("received", len(batch["cases"]), file=sys.stderr, flush=True)
        for case in batch["cases"]:
            spawn_helper = mode.startswith("stream_helper_") and case["ansi"] == (mode == "stream_helper_last")
            if spawn_helper:
                # A subprocess inherits stdout and keeps the pipe open even
                # after its parent has exited. Do not let it hold test stderr.
                subprocess.Popen([sys.executable, "-c", "import time; time.sleep(4)"],
                                 stderr=subprocess.DEVNULL)
                if mode == "stream_helper_exit":
                    sys.exit(9)
                if mode == "stream_helper_short":
                    return
            if mode == "stream_short":
                return
            if mode == "stream_exit":
                sys.exit(1)
            if not case["ansi"] and mode in ("stream_timeout", "stream_closed"):
                if mode == "stream_closed":
                    os.close(sys.stdout.fileno())
                time.sleep(15)
            if spawn_helper or (not case["ansi"] and mode == "stream_crash") or (
                    mode == "stream_resume" and case["id"] == "empty_rollup"):
                os.kill(os.getpid(), signal.SIGKILL)
            row = {"id": case["id"], "ansi": case["ansi"], "unsupported": "after restart"}
            if mode == "stream_reversed":
                row["ansi"] = not case["ansi"]
            print(json.dumps(row), flush=True)
        if mode == "stream_extra":
            print(json.dumps(row), flush=True)
        if mode == "stream_shutdown_exit":
            sys.exit(9)
        if mode == "stream_shutdown_hang":
            time.sleep(15)
        return
    if mode == "crash":
        print("engine stopped", file=sys.stderr)
        sys.exit(9)
    if mode == "invalid":
        print("not JSON")
        return

    if mode == "rows_only":
        name = batch.get("suite", "registered")
        assert len(batch["cases"]) == {
            "registered": 24, "documented": 2680, "apache": apache_counts()[0], "regressions": 625,
        }[name]
    reply = []
    for case in batch["cases"]:
        entry = {"id": case["id"], "ansi": case["ansi"]}
        if mode in ("input_error", "engine_error", "timeout"):
            entry[mode] = "INVALID_INDEX_OF_ZERO"
        elif mode.startswith("ipc"):
            # partition_input selects the complete customers table in ID order.
            stream = customers_ipc(batch)
            entry["result"] = {"ipc_base64": stream}
            if case["ansi"]:
                entry["result"].update({
                    "ipc": {"types": ["integer", None, "string"]},
                    "ipc_base64": {"ipc_base64": "!"},
                    "ipc_truncated": {"ipc_base64": stream[:32]},
                    "ipc_width": {"types": ["integer"]},
                    "ipc_mixed": {"schema": [], "rows": []},
                }[mode])
        elif mode == "variant_null":
            cell = {"$variant": None} if case["ansi"] else None
            entry["result"] = {"names": ["v"], "types": ["variant"], "rows": [[cell]]}
        elif mode == "common":
            entry["result"] = {
                "empty_rollup": {"names": ["n", "total"], "types": ["long", "long"], "rows": [[0, None]]},
                "scalar.math.hex/01": {"names": ["hex(17)"], "types": ["string"], "rows": [["11"]]},
                "ceil-floor-with-scale-param.sql#1": {"names": ["ceil(2.5, 0)"], "types": ["decimal(2,0)"], "rows": [["3"]]},
            }[case["id"]]
        elif mode == "bad_width":
            entry["result"] = {"names": ["n"], "types": ["long"], "rows": [[0, None]]}
        elif mode in ("sql_error", "typed_sql_error") and case["id"] == "try_element_at.sql#1":
            entry["error"] = "INVALID_INDEX_OF_ZERO"
            if mode == "typed_sql_error":
                entry["types"] = ["integer"]
        elif mode == "invalid_struct":
            entry["result"] = {
                "names": ["from_csv(1, 3.14)"],
                "types": [{"type": "struct", "fields": [{"name": "a", "type": "int,f:float"}]}],
                "rows": [[['1,"f":3.14']]],
            }
        elif mode == "broken":
            entry["runner_error"] = "timeout"
        elif mode == "changed" and case["ansi"]:
            entry["error"] = "OTHER_CONDITION"
        elif mode == ("only_false" if case["ansi"] else "only_true"):
            entry["unsupported"] = "missing mode"
        elif mode == "unsafe_text":
            entry["unsupported"] = "</script><em>engine & diagnostic</em>"
        elif mode == "renamed" and case["id"] == "ceil-floor-with-scale-param.sql#1":
            entry["result"] = {"schema": [{"name": "c", "type": "decimal(2,0)"}], "rows": [["3"]]}
        elif case["id"] == "empty_rollup":
            entry["result"] = {
                "schema": [{"name": "n", "type": "long"}, {"name": "total", "type": "long"}],
                "rows": [["0", None]],
            }
            if mode == "legacy_extra":
                entry["result"]["elapsed_ms"] = 1
            if mode == "mixed_fields":
                entry["result"].update(names=["wrong"], types=["integer"])
        else:
            entry["unsupported"] = "no implementation"
        if mode in ("renamed", "both_wrong") and case["id"] == "empty_rollup":
            entry["result"]["schema"][0]["name"] = "renamed"
            if mode == "both_wrong" and case["ansi"]:
                entry["result"]["rows"][0][0] = "1"
        reply.append(entry)
    if mode == "duplicate":
        reply.append(reply[0])
    print("diagnostics", file=sys.stderr)
    json.dump(reply[::-1], sys.stdout)


class Cli(unittest.TestCase):
    def run_cli(self, *args, mode="partial", arrow=False):
        features = ["--features", "arrow"] if arrow else []
        return subprocess.run(
            ["cargo", "run", "--locked", "--quiet", *features, "--", *args, sys.executable,
             str(Path(__file__).resolve()), "--adapter", mode, "--suite", "child argument"],
            cwd=ROOT, text=True, capture_output=True, timeout=180,
        )

    def test_variant_values_survive_the_wire_format(self):
        for case, mode, passed in [
            ("scalar.variant.try_parse_json/02", "variant_null", 1),
            ("variant-field-extractions.sql#11", "variant_precision", 0),
            ("variant-field-extractions.sql#11", "stream_variant_precision", 0),
        ]:
            with self.subTest(mode=mode):
                flags = ("--stream-timeout-ms", "3000") if mode.startswith("stream_") else ()
                run = self.run_cli("run", "--case", case, "--format", "json", *flags, "--", mode=mode)
                self.assertEqual(run.returncode, 1, run.stderr)
                result = json.loads(run.stdout)
                self.assertEqual(result["summary"]["passed"], passed)
                failure, = result["suites"][0]["failures"]
                self.assertEqual(failure["kind"], "value_mismatch")
                self.assertTrue(failure["ansi"])
                if mode.endswith("variant_precision"):
                    self.assertIn("6.12000000000000001", failure["reason"])

    def test_duplicate_variant_results_never_score(self):
        for mode in ("variant_duplicate", "stream_variant_duplicate"):
            with self.subTest(mode=mode):
                flags = ("--stream-timeout-ms", "3000") if mode.startswith("stream_") else ()
                run = self.run_cli("run", "--case", "variant-field-extractions.sql#11",
                                   "--format", "json", *flags, "--", mode=mode)
                self.assertEqual(run.returncode, 2, run.stderr)
                result = json.loads(run.stdout)
                self.assertIn("duplicate", result["error"])
                self.assertNotIn("summary", result)

    def test_version_selects_answers_and_reaches_the_adapter(self):
        args = ("run", "--suite", "registered", "--case", "empty_rollup", "--format", "json")
        for arrow in (False, True):
            inputs = ("--inputs", "arrow") if arrow else ()
            with self.subTest(arrow=arrow), tempfile.TemporaryDirectory() as directory:
                old = self.run_cli(*args, *inputs, "--", mode="version=4.2.0", arrow=arrow)
                self.assertEqual(old.returncode, 0, old.stderr)
                path = Path(directory) / "before.json"
                path.write_text(old.stdout, encoding="utf-8")
                opts = (*args, *inputs, "--spark-version", "4.3.0")
                current = self.run_cli(*opts, "--", mode="version=4.3.0", arrow=arrow)
                self.assertEqual(current.returncode, 0, current.stderr)
                suite, = json.loads(current.stdout)["suites"]
                self.assertEqual(suite["spark_version"], "4.3.0")
                self.assertNotEqual(suite["suite_sha256"], json.loads(old.stdout)["suites"][0]["suite_sha256"])
                mismatch = self.run_cli(*opts, "--baseline", str(path), "--", arrow=arrow)
                self.assertEqual(mismatch.returncode, 2, mismatch.stderr)
                self.assertIn("uses Spark 4.2.0, requested 4.3.0", mismatch.stderr)
                self.assertNotIn("diagnostics", mismatch.stderr)
                path.write_text(current.stdout, encoding="utf-8")
                replay = self.run_cli(*opts, "--baseline", str(path), "--", arrow=arrow)
                self.assertEqual(replay.returncode, 0, replay.stderr)

    def test_versions_control_selection_and_fail_before_starting_an_adapter(self):
        args = ("run", "--suite", "apache", "--case", "group-analytics.sql#105", "--format", "json")
        old = self.run_cli(*args, "--spark-version", "4.2.0", "--")
        self.assertEqual(old.returncode, 2, old.stderr)
        self.assertIn("no cases matched", old.stderr)
        current = self.run_cli(*args, "--spark-version", "4.3.0", "--",
                               mode='failure:{"error":"PLAN_VALIDATION_FAILED_RULE_IN_BATCH"}')
        self.assertEqual(current.returncode, 0, current.stderr)
        self.assertEqual(json.loads(current.stdout)["summary"]["passed"], 1)
        for action in ("run", "reference"):
            invalid = self.run_cli(action, "--spark-version", "4.3.1", "--")
            self.assertEqual(invalid.returncode, 2, invalid.stderr)
            self.assertIn("unsupported Spark version", invalid.stderr)
            self.assertNotIn("diagnostics", invalid.stderr)

    def test_input_modes_are_explicit_and_cannot_share_a_baseline(self):
        args = ("run", "--suite", "registered", "--case", "empty_rollup", "--format", "json")
        sql = self.run_cli(*args, "--")
        self.assertEqual(sql.returncode, 0, sql.stderr)
        previous = json.loads(sql.stdout)
        self.assertEqual(previous.pop("input_mode"), "sql")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "baseline.json"
            check = ("--baseline", str(path), "--")
            path.write_text(json.dumps(previous), encoding="utf-8")
            legacy = self.run_cli(*args, "--inputs", "sql", *check, arrow=True)
            self.assertEqual(legacy.returncode, 0, legacy.stderr)
            args += ("--inputs", "arrow")
            mismatch = self.run_cli(*args, *check, arrow=True)
            self.assertEqual(mismatch.returncode, 2)
            self.assertIn("baseline uses sql inputs", mismatch.stderr)
            self.assertNotIn("diagnostics", mismatch.stderr)
            previous["input_mode"] = "arrow"
            path.write_text(json.dumps(previous), encoding="utf-8")
            mismatch = self.run_cli(*args, *check, arrow=True)
            self.assertEqual(mismatch.returncode, 2)
            self.assertIn("different Spark version, selection or reference data", mismatch.stderr)
            self.assertNotIn("diagnostics", mismatch.stderr)
            current = self.run_cli(*args, "--", mode="arrow", arrow=True)
            self.assertEqual(current.returncode, 0, current.stderr)
            self.assertEqual(json.loads(current.stdout)["input_mode"], "arrow")
            path.write_text(current.stdout, encoding="utf-8")
            mismatch = self.run_cli(*args[:-2], *check)
            self.assertEqual(mismatch.returncode, 2)
            self.assertIn("baseline uses arrow inputs", mismatch.stderr)
            self.assertNotIn("diagnostics", mismatch.stderr)
            rerun = self.run_cli(*args, *check, mode="arrow", arrow=True)
            self.assertEqual(rerun.returncode, 0, rerun.stderr)
            self.assertEqual(json.loads(rerun.stdout)["comparison"]["regressions"], [])

    def test_arrow_inputs_require_the_feature_and_an_external_adapter(self):
        missing = self.run_cli("run", "--inputs", "arrow")
        self.assertEqual(missing.returncode, 2)
        self.assertIn("--features arrow", missing.stderr)
        reference = self.run_cli("reference", "--inputs", "arrow", arrow=True)
        self.assertEqual(reference.returncode, 2)
        self.assertIn("always uses SQL inputs", reference.stderr)

    def test_arrow_replies_are_independent_of_input_mode(self):
        args = ("run", "--case", "partition_input", "--format", "json")
        missing = self.run_cli(*args, "--", mode="ipc")
        self.assertEqual(missing.returncode, 2)
        self.assertIn("--features arrow", json.loads(missing.stdout)["error"])
        for inputs in ("sql", "arrow"):
            with self.subTest(inputs=inputs):
                result = self.run_cli(*args, "--inputs", inputs, "--", mode="ipc", arrow=True)
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                report = json.loads(result.stdout)
                self.assertEqual(report["input_mode"], inputs)
                self.assertEqual(report["summary"]["passed"], 2)

    def test_bad_arrow_payload_fails_only_its_case(self):
        args = ("run", "--case", "partition_input", "--format", "json", "--")
        for mode in ("ipc_base64", "ipc_truncated", "ipc_width"):
            with self.subTest(mode=mode):
                result = self.run_cli(*args, mode=mode, arrow=True)
                self.assertEqual(result.returncode, 1, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report["summary"]["passed"], 1)
                self.assertEqual(report["summary"]["runner_error"], 1)
                failure, = report["suites"][0]["failures"]
                self.assertTrue(failure["ansi"])
                self.assertIn("Arrow IPC result", failure["reason"])
        mixed = self.run_cli(*args, mode="ipc_mixed", arrow=True)
        self.assertEqual(mixed.returncode, 2, mixed.stderr)
        self.assertNotIn("summary", json.loads(mixed.stdout))

    def test_one_result_shape_works_for_all_collections(self):
        for case in ("empty_rollup", "scalar.math.hex/01", "ceil-floor-with-scale-param.sql#1"):
            with self.subTest(case=case):
                result = self.run_cli("run", "--case", case, "--ansi", "true", "--format", "json",
                                      "--", mode="common")
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                self.assertEqual(json.loads(result.stdout)["summary"]["passed"], 1)

    def test_invalid_common_rows_are_adapter_errors(self):
        result = self.run_cli("run", "--case", "empty_rollup", "--format", "json", "--", mode="bad_width")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertEqual(json.loads(result.stdout)["summary"]["runner_error"], 2)

    def test_legacy_results_can_include_engine_diagnostics(self):
        result = self.run_cli("run", "--case", "empty_rollup", "--format", "json", "--", mode="legacy_extra")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["summary"]["passed"], 2)

    def test_conflicting_result_shapes_cannot_fall_back_to_legacy(self):
        result = self.run_cli("run", "--case", "empty_rollup", "--format", "json", "--", mode="mixed_fields")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertNotIn("summary", json.loads(result.stdout))

    def test_all_suites_share_one_json_report(self):
        result = self.run_cli("run", "--format", "json", "--")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["report_version"], 1)
        self.assertEqual([s["name"] for s in report["suites"]],
                         ["registered", "documented", "apache", "regressions"])
        total = sum(s["summary"]["total"] for s in report["suites"])
        self.assertEqual(report["summary"]["total"], total)
        self.assertEqual(report["summary"]["passed"], 2)
        rows, errors = apache_counts()
        self.assertEqual(report["coverage"], {
            "expected_rows": {"passed": 2, "total": 24 + 2680 + rows + 625},
            "expected_sql_error": {"passed": 0, "total": 184 + errors + 159},
        })
        self.assertEqual(report["suites"][1]["coverage"]["expected_sql_error"]["total"], 184)
        self.assertEqual(report["summary"]["unsupported"], total - 2)
        self.assertAlmostEqual(report["summary"]["compatibility_percent"], 200 / total)
        self.assertEqual(report["suites"][0]["failures"][0]["kind"], "unsupported")
        self.assertIn("diagnostics", result.stderr)

    def test_profiles_filter_all_suites_before_launch(self):
        for profile in ("data", "schema"):
            result = self.run_cli("run", "--profile", profile, "--format", "json", "--", mode="rows_only")
            self.assertEqual(result.returncode, 1, result.stderr)
            report = json.loads(result.stdout)
            self.assertEqual(report["profile"], profile)
            self.assertEqual(report["coverage"]["expected_sql_error"], {"passed": 0, "total": 0})
            total = 24 + 2680 + apache_counts()[0] + 625
            self.assertEqual(report["summary"]["total"], total)
            self.assertEqual(report["summary"]["unsupported"], total - 2)
            self.assertNotIn("cases", report["suites"][0])
            empty = self.run_cli("run", "--case", "try_element_at.sql#1", "--profile", profile,
                                 "--format", "json", "--")
            self.assertEqual(empty.returncode, 2)
            self.assertIn("no cases matched", json.loads(empty.stdout)["error"])
            self.assertNotIn("diagnostics", empty.stderr)

    def test_only_names_are_ignored_in_data(self):
        for profile in ("data", "schema", "full"):
            with self.subTest(profile=profile):
                args = ("run", "--profile", profile, "--format", "json")
                result = self.run_cli(*args, "--case", "empty_rollup", "--", mode="both_wrong")
                self.assertEqual(result.returncode, 1, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report["row_comparison"], {
                    "total": 2, "data_passed": 1, "schema_passed": 0, "column_names_only": 1,
                })
                self.assertEqual(report["suites"][0]["row_comparison"], report["row_comparison"])
                self.assertEqual(report["summary"]["passed"], int(profile == "data"))
                self.assertEqual(report["summary"]["value_mismatch"], int(profile == "data"))
                single = self.run_cli(*args, "--case", "ceil-floor-with-scale-param.sql#1",
                                      "--ansi", "true", "--", mode="renamed")
                self.assertEqual(single.returncode, int(profile != "data"), single.stderr)
                self.assertEqual(json.loads(single.stdout)["row_comparison"]["column_names_only"], 1)
        result = self.run_cli("run", "--profile", "data", "--case", "empty_rollup", "--", mode="renamed")
        self.assertEqual(result.returncode, 0)
        self.assertIn("Profile: data", result.stdout)
        self.assertIn("Column names only: 2", result.stdout)

    def test_float_tolerance_changes_scores_and_baseline_identity(self):
        opts = ("run", "--suite", "apache", "--case", "linear-regression.sql#18", "--format", "json")
        near = ("--float-rtol", "1e-12")
        reply = {"result": {"names": ["regr_sxy(y, x)"], "types": ["double"], "rows": [[239.99999999999997]]}}

        def check(*args):
            return self.run_cli(*opts, *args, "--", mode="failure:" + json.dumps(reply))

        exact = check()
        self.assertEqual(exact.returncode, 1, exact.stderr)
        self.assertEqual(json.loads(exact.stdout)["summary"]["value_mismatch"], 1)
        self.assertNotIn("float_tolerance", exact.stdout)
        self.assertEqual(exact.stdout, check("--float-atol", "0", "--float-rtol", "-0").stdout)
        run = check(*near)
        self.assertEqual(run.returncode, 0, run.stderr)
        score = json.loads(run.stdout)
        suite, = score["suites"]
        self.assertNotEqual(suite["suite_sha256"], json.loads(exact.stdout)["suites"][0]["suite_sha256"])
        for block in (score, suite):
            self.assertEqual(block["float_tolerance"], {"absolute": 0, "relative": 1e-12})
            self.assertEqual(block["row_comparison"]["within_tolerance"], 1)
        stream = self.run_cli(*opts, *near, "--stream-timeout-ms", "3000", "--",
                              mode="stream_failure:" + json.dumps(reply))
        self.assertEqual(stream.returncode, 0, stream.stderr)
        self.assertEqual(stream.stdout, run.stdout)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "reference.json"
            baseline = ("--baseline", str(path))
            path.write_text(run.stdout, encoding="utf-8")
            self.assertEqual(check(*near, *baseline).returncode, 0)
            for flags in [(), ("--float-rtol", "1e-11"), ("--float-atol", "1e-12")]:
                mismatch = check(*flags, *baseline)
                self.assertEqual(mismatch.returncode, 2)
                self.assertIn("float tolerance", json.loads(mismatch.stdout)["error"])
                self.assertNotIn("diagnostics", mismatch.stderr)
            suite.pop("float_tolerance")
            path.write_text(json.dumps(score), encoding="utf-8")
            self.assertIn("inconsistent float tolerance", check(*near, *baseline).stdout)
            score.pop("float_tolerance")
            path.write_text(json.dumps(score), encoding="utf-8")
            self.assertEqual(check(*baseline).returncode, 2)
            path.write_text(exact.stdout, encoding="utf-8")
            self.assertEqual(check(*near, *baseline).returncode, 2)

    def test_float_bounds_must_be_finite_nonnegative_and_explicit(self):
        for flag in ["--float-atol", "--float-rtol"]:
            for invalid in ["-1", "NaN", "inf", "1e500", "no"]:
                with self.subTest(flag=flag, value=invalid):
                    result = self.run_cli("run", flag, invalid, "--")
                    self.assertEqual(result.returncode, 2)
                    self.assertIn("float", result.stderr)
                    self.assertNotIn("diagnostics", result.stderr)
            ref = self.run_cli("reference", flag, "1e-6")
            self.assertEqual(ref.returncode, 2)
            self.assertIn("always compares floats exactly", ref.stderr)

    def test_float_bounds_distinguish_underflow_from_zero_and_subnormals(self):
        args = ("run", "--suite", "registered", "--case", "empty_rollup", "--format", "json")
        for flag, field in [("--float-atol", "absolute"), ("--float-rtol", "relative")]:
            for tiny in ["1e-324", "-1E-324", "0." + "0" * 324 + "1"]:
                with self.subTest(flag=flag, value=tiny):
                    bad = self.run_cli(*args, flag, tiny, "--")
                    self.assertEqual(bad.returncode, 2)
                    self.assertIn("underflow", bad.stderr)
                    self.assertNotIn("diagnostics", bad.stderr)
            zero = self.run_cli(*args, flag, "-0.00E-999", "--")
            self.assertEqual(zero.returncode, 0, zero.stderr)
            self.assertNotIn("float_tolerance", json.loads(zero.stdout))
            small = self.run_cli(*args, flag, "5e-324", "--")
            self.assertEqual(small.returncode, 0, small.stderr)
            self.assertEqual(json.loads(small.stdout)["float_tolerance"][field], 5e-324)

    def test_profile_is_part_of_the_baseline_even_for_identical_queries(self):
        path = self.save_baseline("only_false")
        args = ("run", "--case", "empty_rollup", "--format", "json")
        baseline = ("--baseline", str(path), "--")
        old = json.loads(path.read_text())
        del old["profile"]
        del old["suites"][0]["profile"]
        path.write_text(json.dumps(old))
        legacy = self.run_cli(*args, "--profile", "full", *baseline, mode="only_false")
        self.assertEqual(legacy.returncode, 0, legacy.stderr)
        data = self.run_cli(*args, "--profile", "data", "--", mode="renamed")
        self.assertEqual(data.returncode, 0, data.stderr)
        path.write_text(data.stdout)
        relaxed = json.loads(data.stdout)
        self.assertNotEqual(old["suites"][0]["suite_sha256"], relaxed["suites"][0]["suite_sha256"])
        for profile in ("schema", "full"):
            result = self.run_cli(*args, "--profile", profile, *baseline)
            self.assertEqual(result.returncode, 2)
            self.assertIn("profile", json.loads(result.stdout)["error"])
            self.assertNotIn("diagnostics", result.stderr)
        changed = self.run_cli(*args, "--profile", "data", *baseline, mode="both_wrong")
        self.assertEqual(changed.returncode, 1)
        diff = json.loads(changed.stdout)["comparison"]
        self.assertEqual([x["after"] for x in diff["regressions"]], ["value_mismatch"])
        # A modified profile field cannot override the digest.
        relaxed["profile"] = "schema"
        relaxed["suites"][0]["profile"] = "schema"
        path.write_text(json.dumps(relaxed))
        mismatch = self.run_cli(*args, "--profile", "schema", *baseline)
        self.assertEqual(mismatch.returncode, 2)
        self.assertNotIn("diagnostics", mismatch.stderr)

    def test_offline_html_keeps_details_and_escapes_engine_data(self):
        args = ("run", "--format", "html", "--case", "empty_rollup", "--profile", "data", "--")
        for mode in ("both_wrong", "unsafe_text"):
            result = self.run_cli(*args, mode=mode)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertTrue(result.stdout.startswith("<!doctype html>"))
            self.assertNotIn("</script><em>", result.stdout)
            payload = result.stdout.split('id="report">', 1)[1].split("</script>", 1)[0]
            report = json.loads(payload)
            first, second = report["suites"][0]["cases"]
            self.assertFalse(first["ansi"])
            self.assertIn("sum(id)", first["sql"])
            self.assertEqual(json.loads(first["expected"])["rows"], [["0", None]])
            if mode == "both_wrong":
                self.assertTrue(first["column_names_only"])
                self.assertEqual(second["failure"]["kind"], "value_mismatch")
            else:
                self.assertIn("</script><em>", json.loads(first["actual"])["unsupported"])

    def test_filtered_apache_case_keeps_local_inputs_without_setup_statements(self):
        for name, views in [("cross-join.sql#12", ["nt1", "nt2", "A", "B", "C", "D"]),
                            ("csv-functions.sql#16", [])]:
            result = self.run_cli("run", "--format", "html", "--case", name, "--profile", "data", "--")
            self.assertEqual(result.returncode, 1, result.stderr)
            payload = result.stdout.split('id="report">', 1)[1].split("</script>", 1)[0]
            suite, = json.loads(payload)["suites"]
            self.assertEqual(suite["tables"], {})
            case, = suite["cases"]
            self.assertEqual([v["name"] for v in case["views"]], views)
            self.assertEqual(case["id"], name)

    def test_matching_sql_error_has_its_own_count(self):
        result = self.run_cli("run", "--case", "try_element_at.sql#1", "--format", "json",
                              "--", mode="sql_error")
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["coverage"], {
            "expected_rows": {"passed": 0, "total": 0},
            "expected_sql_error": {"passed": 1, "total": 1},
        })
        self.assertEqual(report["suites"][0]["coverage"], report["coverage"])

    def test_sql_conditions_keep_the_engine_message_in_both_protocols(self):
        code = "DIVIDE_BY_ZERO"
        for prefix, flags in [("", ()), ("stream_", ("--stream-timeout-ms", "3000"))]:
            for reply, expected in [
                ({"error": "[DIVIDE_BY_ZERO] raw </script>"}, code),
                ({"condition": code, "error": "[OTHER] raw </script>"}, code),
                ({"condition": "OTHER", "error": "[DIVIDE_BY_ZERO] raw </script>"}, "OTHER"),
                ({"error": "query text contains [DIVIDE_BY_ZERO]"}, None),
                ({"engine_error": "[DIVIDE_BY_ZERO] crash"}, None),
            ]:
                with self.subTest(prefix=prefix, reply=reply):
                    mode = prefix + "failure:" + json.dumps(reply)
                    run = self.run_cli("run", "--case", "try_aggregates.sql#11",
                                       "--format", "html", *flags, "--", mode=mode)
                    self.assertEqual(run.returncode, 0 if expected == code else 1, run.stderr)
                    payload = run.stdout.split('id="report">', 1)[1].split("</script>", 1)[0]
                    suite, = json.loads(payload)["suites"]
                    if expected is None:
                        self.assertNotIn("sql_diagnostics", suite)
                    else:
                        self.assertEqual(suite["sql_diagnostics"], [{
                            "id": "try_aggregates.sql#11", "ansi": True,
                            "message": reply["error"], "condition": expected,
                        }])
                        self.assertEqual(json.loads(suite["cases"][0]["actual"])["error"], expected)

    def test_failure_output_keeps_original_message(self):
        reply = {"error": "[42] no function hex(int) on line 3"}
        run = self.run_cli("run", "--case", "scalar.math.hex/01", "--ansi", "true",
                           "--", mode="failure:" + json.dumps(reply))
        self.assertEqual(run.returncode, 1, run.stderr)
        self.assertIn(reply["error"], run.stderr)

    @unittest.skipIf(os.name == "nt", "uses a POSIX executable")
    def test_python_helper_name_remains_an_adapter_in_shorthand(self):
        with tempfile.TemporaryDirectory() as tmp:
            adapter = Path(tmp) / "python-helper"
            adapter.write_text("#!/bin/sh\nexit 49\n", encoding="utf-8")
            adapter.chmod(0o755)
            result = subprocess.run(
                ["cargo", "run", "--quiet", "--locked", "--", "python-helper"],
                cwd=ROOT, env=dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"]),
                capture_output=True, text=True, timeout=180,
            )
            self.assertEqual(result.returncode, 2)
            self.assertIn("49", result.stderr)

    def test_sql_condition_preserves_required_types_and_rejects_mixed_outcomes(self):
        args = ("run", "--case", "scalar.misc.raise_error/ordinary-01", "--ansi", "false",
                "--format", "json", "--")
        for types, passed in [([], False), (["void"], True), (["integer"], False)]:
            reply = {"error": "engine message", "condition": "USER_RAISED_EXCEPTION", "types": types}
            run = self.run_cli(*args, mode="failure:" + json.dumps(reply))
            self.assertEqual(run.returncode, 0 if passed else 1, run.stderr)
            report = json.loads(run.stdout)
            self.assertEqual(report["summary"]["type_mismatch"], int(not passed))
            self.assertEqual(report["suites"][0]["sql_diagnostics"][0]["message"], "engine message")
        for reply in [{"runner_error": "failed", "condition": "USER_RAISED_EXCEPTION"},
                      {"error": "sql", "engine_error": "panic", "condition": "USER_RAISED_EXCEPTION"},
                      {"error": "sql", "condition": ""},
                      {"error": "sql", "condition": "[USER_RAISED_EXCEPTION] text"},
                      {"error": "sql", "condition": None}]:
            run = self.run_cli(*args, mode="failure:" + json.dumps(reply))
            self.assertEqual(run.returncode, 2, run.stderr)
            self.assertNotIn("summary", json.loads(run.stdout))

    def test_extra_plan_types_do_not_turn_an_apache_error_into_a_regression(self):
        args = ("run", "--case", "try_element_at.sql#1", "--format", "json")
        before = self.run_cli(*args, "--", mode="sql_error")
        self.assertEqual(before.returncode, 0, before.stderr)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "baseline.json"
            path.write_text(before.stdout, encoding="utf-8")
            after = self.run_cli(*args, "--baseline", str(path), "--", mode="typed_sql_error")
        self.assertEqual(after.returncode, 0, after.stderr)
        report = json.loads(after.stdout)
        self.assertEqual(report["summary"]["passed"], 1)
        self.assertEqual(report["comparison"]["regressions"], [])

    def test_invalid_struct_type_is_a_conversion_failure(self):
        run = self.run_cli("run", "--case", "csv-functions.sql#1", "--format", "json",
                           "--", mode="invalid_struct")
        self.assertEqual(run.returncode, 1, run.stderr)
        report = json.loads(run.stdout)
        self.assertEqual(report["summary"]["runner_error"], 1)
        self.assertIn("int,f:float", report["suites"][0]["failures"][0]["reason"])

    def test_original_invocation_still_runs_registered_only(self):
        result = self.run_cli()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("registered: 2/24 passed", result.stdout)
        self.assertIn("Unsupported: 22", result.stdout)
        self.assertNotIn("documented", result.stdout)

    def test_only_launch_matching_cases_and_modes(self):
        for opts, count in [((), 2), (("--ansi", "false"), 1), (("--ansi", "true"), 1)]:
            with self.subTest(opts=opts):
                result = self.run_cli("run", "--format", "json", "--case", "empty_rollup", *opts, "--")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stderr.count("diagnostics"), 1)
                report = json.loads(result.stdout)
                self.assertEqual([s["name"] for s in report["suites"]], ["registered"])
                self.assertEqual(report["summary"]["total"], count)
                self.assertEqual(report["summary"]["passed"], count)
        result = self.run_cli("run", "--format", "json", "--case", "math.sql#1", "--")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["summary"]["total"], 1)
        self.assertEqual(report["suites"][0]["failures"][0]["id"], "math.sql#1")

    def test_empty_selections_are_errors_without_spawning_children(self):
        for opts in [("--case", "missing"), ("--suite", "apache", "--ansi", "false")]:
            with self.subTest(opts=opts):
                result = self.run_cli("run", "--format", "json", *opts, "--")
                self.assertEqual(result.returncode, 2)
                self.assertNotIn("diagnostics", result.stderr)
                self.assertIn("no cases matched", json.loads(result.stdout)["error"])

    def save_baseline(self, mode):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "before.json"
        before = self.run_cli("run", "--case", "empty_rollup", "--format", "json", "--", mode=mode)
        self.assertEqual(before.returncode, 1, before.stderr)
        path.write_text(before.stdout, encoding="utf-8")
        return path

    def test_compare_individual_modes_even_when_the_pass_count_is_unchanged(self):
        path = self.save_baseline("only_false")
        args = ("run", "--case", "empty_rollup", "--format", "json", "--baseline", str(path), "--")
        result = self.run_cli(*args, mode="only_true")
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["summary"]["passed"], 1)
        diff = report["comparison"]
        self.assertEqual(diff["regressions"], [{
            "suite": "registered", "id": "empty_rollup", "ansi": False,
            "before": None, "after": "unsupported",
        }])
        self.assertEqual(diff["fixes"], [{
            "suite": "registered", "id": "empty_rollup", "ansi": True,
            "before": "unsupported", "after": None,
        }])
        same = self.run_cli(*args, mode="only_false")
        self.assertEqual(same.returncode, 0, same.stderr)
        self.assertEqual(json.loads(same.stdout)["comparison"]["unchanged_failures"], 1)
        fixed = self.run_cli(*args)
        self.assertEqual(fixed.returncode, 0, fixed.stderr)
        self.assertEqual(len(json.loads(fixed.stdout)["comparison"]["fixes"]), 1)
        changed = self.run_cli(*args, mode="changed")
        self.assertEqual(changed.returncode, 1, changed.stderr)
        change, = json.loads(changed.stdout)["comparison"]["changed_failures"]
        self.assertEqual((change["before"], change["after"]), ("unsupported", "error_mismatch"))

    def test_text_output_omits_known_failures(self):
        path = self.save_baseline("only_false")
        args = ("run", "--case", "empty_rollup", "--baseline", str(path), "--")
        same = self.run_cli(*args, mode="only_false")
        self.assertEqual(same.returncode, 0, same.stderr)
        self.assertIn("Unchanged failures: 1", same.stdout)
        self.assertNotIn("empty_rollup", same.stderr)
        changed = self.run_cli(*args, mode="only_true")
        self.assertEqual(changed.returncode, 1, changed.stderr)
        self.assertIn("empty_rollup ANSI=false", changed.stderr)
        self.assertIn("Fixed registered: empty_rollup ANSI=true", changed.stdout)

    def test_a_baseline_never_excuses_runner_errors_or_reference_failures(self):
        path = self.save_baseline("broken")
        result = self.run_cli("run", "--case", "empty_rollup", "--baseline", str(path), "--", mode="broken")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Runner error: 2", result.stdout)
        self.assertIn("Unchanged failures: 2", result.stdout)
        self.assertEqual(result.stderr.count("empty_rollup ANSI="), 2)
        reference = self.run_cli("reference", "--baseline", str(path))
        self.assertEqual(reference.returncode, 2)
        self.assertIn("does not accept --baseline", reference.stderr)

    def test_inconsistent_or_unrelated_baselines_cannot_produce_a_score(self):
        path = self.save_baseline("only_false")
        original = path.read_text(encoding="utf-8")
        for field in ["version", "digest", "spark", "unknown", "duplicate", "summary", "mode", "broken"]:
            with self.subTest(field=field):
                report = json.loads(original)
                suite = report["suites"][0]
                opts = []
                if field == "version":
                    report["report_version"] = 42
                elif field == "digest":
                    suite["suite_sha256"] = "0" * 64
                elif field == "spark":
                    suite["spark_version"] = "4.1.0"
                elif field == "unknown":
                    suite["failures"][0]["id"] = "not_in_selection"
                elif field == "duplicate":
                    report["suites"].append(suite)
                elif field == "summary":
                    report["summary"]["passed"] = 2
                elif field == "mode":
                    opts = ["--ansi", "true"]
                elif field == "broken":
                    report = {"report_version": 1, "error": "adapter stopped"}
                path.write_text(json.dumps(report), encoding="utf-8")
                result = self.run_cli("run", "--format", "json", "--case", "empty_rollup",
                                      *opts, "--baseline", str(path), "--")
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertNotIn("diagnostics", result.stderr)
                body = json.loads(result.stdout)
                self.assertIn("baseline", body["error"])
                self.assertNotIn("summary", body)

    def test_no_partial_score_for_invalid_or_aborted_batches(self):
        for mode in ["duplicate", "invalid", "crash"]:
            with self.subTest(mode=mode):
                result = self.run_cli("run", "--suite", "registered", "--format", "json", "--", mode=mode)
                self.assertEqual(result.returncode, 2, result.stderr)
                report = json.loads(result.stdout)
                self.assertIn("registered", report["error"])
                self.assertNotIn("summary", report)

    def test_stream_does_not_score_a_failed_request_write(self):
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "started"
            result = self.run_cli("run", "--suite", "apache", "--format", "json",
                                  "--stream-timeout-ms", "2000", "--",
                                  mode=f"stream_incomplete:{marker}")
            self.assertTrue(marker.exists())
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertNotIn("unexpected restart", result.stderr)
            report = json.loads(result.stdout)
            self.assertIn("adapter input", report["error"])
            self.assertNotIn("summary", report)

    def test_stream_missing_arrow_stops_before_restarting(self):
        result = self.run_cli("run", "--suite", "registered", "--format", "json",
                              "--stream-timeout-ms", "1000", "--", mode="stream_ipc_stall")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("--features arrow", json.loads(result.stdout)["error"])
        self.assertEqual([s for s in result.stderr.splitlines() if s.startswith("started ")],
                         ["started 24"])

    def test_stream_with_arrow_recovers_after_a_bad_ipc_result(self):
        result = self.run_cli("run", "--case", "partition_input", "--format", "json",
                              "--stream-timeout-ms", "3000", "--", mode="stream_ipc_corrupt",
                              arrow=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        summary = json.loads(result.stdout)["summary"]
        self.assertEqual((summary["runner_error"], summary["passed"]), (1, 1))

    @unittest.skipIf(sys.platform == "win32", "requires Unix signals")
    def test_stream_cancellation_reaps_the_worker_and_closes_helper_pipes(self):
        build = subprocess.check_output(["cargo", "build", "--locked", "--quiet", "--message-format=json",
                                         "--bin", "spark-sql-conformance"], cwd=ROOT, text=True)
        binary, = [m["executable"] for m in map(json.loads, build.splitlines()) if m.get("executable")]
        args = [binary, "run", "--case", "empty_rollup", "--stream-timeout-ms", "10000",
                "--", sys.executable, str(Path(__file__).resolve()), "--adapter",
                "stream_cancel", "--suite", "child argument"]
        # Shells can ignore SIGQUIT for background jobs. Set the disposition
        # only in the child, and suppress core dumps when testing SIGQUIT.
        launch = """
import os, resource, signal, sys
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
signal.signal(int(sys.argv[1]), signal.SIG_DFL)
signal.signal(signal.SIGHUP, signal.SIG_IGN if sys.argv[2] else signal.SIG_DFL)
os.execv(sys.argv[3], sys.argv[3:])
"""
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT):
            nohup = sig == signal.SIGTERM
            command = [sys.executable, "-c", launch, str(int(sig)), "nohup" if nohup else "", *args]
            with self.subTest(sig=sig), tempfile.TemporaryFile() as out:
                with subprocess.Popen(command, cwd=ROOT, start_new_session=True,
                                      stdout=out, stderr=subprocess.PIPE) as cli:
                    worker = None
                    try:
                        self.assertTrue(select.select([cli.stderr], [], [], 5)[0], "adapter did not start")
                        worker = int(cli.stderr.readline())
                        if nohup:
                            os.killpg(cli.pid, signal.SIGHUP)
                            with self.assertRaises(subprocess.TimeoutExpired):
                                cli.wait(timeout=0.2)
                        os.killpg(cli.pid, sig)
                        self.assertEqual(cli.wait(timeout=5), -sig)
                        with self.assertRaises(ProcessLookupError):
                            os.kill(worker, 0)
                        cli.communicate(timeout=5)
                        worker = None
                        self.assertEqual(out.tell(), 0)
                    finally:
                        if worker is not None:
                            try:
                                os.killpg(worker, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                        if cli.poll() is None:
                            cli.kill()

    def test_stream_restarts_only_the_unfinished_suffix(self):
        modes = {"stream_timeout": "timeout", "stream_closed": "timeout"}
        if sys.platform != "win32":
            modes["stream_crash"] = "engine_error"
            modes["stream_helper_crash"] = "engine_error"
        for mode, kind in modes.items():
            with self.subTest(mode=mode):
                r = self.run_cli("run", "--case", "empty_rollup", "--format", "json",
                                 "--inputs", "arrow", "--stream-timeout-ms", "1500", "--",
                                 mode=mode, arrow=True)
                self.assertEqual(r.returncode, 1, r.stderr)
                report = json.loads(r.stdout)
                self.assertEqual(report["summary"][kind], 1)
                self.assertEqual(report["summary"]["runner_error"], 0)
                self.assertEqual(report["row_comparison"]["total"], 2)
                self.assertEqual([(f["ansi"], f["kind"]) for f in report["suites"][0]["failures"]],
                                 [(False, kind), (True, "unsupported")])

    @unittest.skipIf(sys.platform == "win32", "requires Unix process groups")
    def test_stream_worker_exit_is_independent_of_inherited_stdout(self):
        for mode in ("stream_helper_exit", "stream_helper_short"):
            with self.subTest(mode=mode):
                r = self.run_cli("run", "--case", "empty_rollup", "--format", "json",
                                 "--stream-timeout-ms", "1000", "--", mode=mode)
                self.assertEqual(r.returncode, 2, r.stderr)
                report = json.loads(r.stdout)
                self.assertNotIn("summary", report)
                self.assertIn("9" if mode == "stream_helper_exit" else "ended before", report["error"])

        result = self.run_cli("run", "--case", "empty_rollup", "--format", "json",
                              "--stream-timeout-ms", "1000", "--", mode="stream_helper_last")
        self.assertEqual(result.returncode, 1, result.stderr)
        failures = json.loads(result.stdout)["suites"][0]["failures"]
        self.assertEqual([(f["ansi"], f["kind"]) for f in failures],
                         [(False, "unsupported"), (True, "engine_error")])

    def test_stream_startup_and_shutdown_failures_have_no_score(self):
        for mode in ("stream_startup_exit", "stream_shutdown_exit",
                     "stream_startup_hang", "stream_shutdown_hang"):
            with self.subTest(mode=mode):
                r = self.run_cli("run", "--case", "empty_rollup", "--format", "json",
                                 "--stream-timeout-ms", "1000", "--", mode=mode)
                self.assertEqual(r.returncode, 2, r.stderr)
                report = json.loads(r.stdout)
                self.assertNotIn("summary", report)
                if mode.endswith("hang"):
                    self.assertIn("shutdown" if "shutdown" in mode else "readiness", report["error"])
                else:
                    self.assertIn("9", report["error"])

    def test_stream_protocol_errors_never_produce_partial_scores(self):
        for mode in ("stream_short", "stream_reversed", "stream_extra", "stream_exit",
                     "stream_duplicate_ready", "partial"):
            with self.subTest(mode=mode):
                r = self.run_cli("run", "--case", "empty_rollup", "--format", "json",
                                 "--stream-timeout-ms", "3000", "--", mode=mode)
                self.assertEqual(r.returncode, 2, r.stderr)
                self.assertNotIn("summary", json.loads(r.stdout))
        for args in [("reference", "--stream-timeout-ms", "2000"),
                     ("run", "--stream-timeout-ms", "0"), ("run", "--stream-timeout-ms", "-1")]:
            self.assertEqual(self.run_cli(*args).returncode, 2)

    @unittest.skipIf(sys.platform == "win32", "requires Unix signals")
    def test_stream_keeps_the_completed_prefix_across_multiple_crashes(self):
        result = self.run_cli("run", "--suite", "registered", "--format", "json",
                              "--inputs", "arrow", "--stream-timeout-ms", "3000", "--",
                              mode="stream_resume", arrow=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        summary = json.loads(result.stdout)["summary"]
        self.assertEqual((summary["total"], summary["unsupported"], summary["engine_error"]),
                         (24, 22, 2))
        cases = json.loads((REFERENCE / "registered-queries.json").read_text())["cases"]
        sizes = [24] + [23-i for i, q in enumerate(cases) if q["id"] == "empty_rollup" and i < 23]
        self.assertEqual([int(line.split()[1]) for line in result.stderr.splitlines()
                          if line.startswith("received ")], sizes)

    def test_only_input_rejections_can_be_known_compatibility_failures(self):
        for mode in ("input_error", "engine_error", "timeout"):
            with self.subTest(mode=mode):
                r = self.run_cli("run", "--case", "try_element_at.sql#1", "--format", "json",
                                 "--", mode=mode)
                self.assertEqual(r.returncode, 1, r.stderr)
                self.assertEqual(json.loads(r.stdout)["summary"][mode], 1)
                path = self.save_baseline(mode)
                r = self.run_cli("run", "--case", "empty_rollup", "--baseline", str(path), "--",
                                 mode=mode)
                self.assertEqual(r.returncode, 0 if mode == "input_error" else 1, r.stderr)
                self.assertIn("Unchanged failures: 2", r.stdout)
                self.assertEqual(r.stderr.count("empty_rollup ANSI="), 0 if mode == "input_error" else 2)

    def test_reference_rejects_an_external_executor(self):
        result = self.run_cli("reference")
        self.assertEqual(result.returncode, 2)
        self.assertIn("reference does not take", result.stderr)

    def test_reject_invalid_options_before_launching_the_child(self):
        for args in [("--suite", "bad"), ("--format", "bad"), ("--case", ""),
                     ("--ansi", "bad"), ("--inputs", "bad"), ("--profile", "unknown"), ("--unknown",)]:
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
