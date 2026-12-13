"""Validate the release artifact without downloading or starting any engine."""
import copy
import json
import unittest

import board
import snapshot


class Snapshot(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = snapshot.case_list()
        cls.result = board.load(snapshot.HERE / "snapshot.json")

    def test_offline_page_round_trips_sql_and_all_results(self):
        cases = copy.deepcopy(self.cases)
        cases[0][4] = "SELECT '</script><img>'"
        page = snapshot.page(self.result, cases)
        payload = page.split('id="results">', 1)[1].split("</script>", 1)[0]
        parsed = json.loads(payload)
        self.assertEqual(parsed["cases"], cases)
        self.assertEqual(len(parsed["details"]), len(cases))
        self.assertIn("customers", json.loads(parsed["details"][0])["views"])
        for c, text in zip(cases, parsed["details"], strict=True):
            answer = json.loads(text)
            self.assertEqual("error" in answer.get("expected", answer), bool(c[3]))
        self.assertEqual({f"{r['id']}-{r['mode']}": r["status"] for r in parsed["runs"]},
                         self.result["runs"])
        self.assertEqual(page.count("data:font/woff2;base64,"), 3)
        self.assertNotIn("/*SCRIPT*/", page)

    def test_reject_stale_engines_fixtures_and_incomplete_output(self):
        for edit in [
            lambda d: d.update(roster_sha256="other"),
            lambda d: d["fixtures"].pop("arrow-inputs"),
            lambda d: d["runs"].pop(next(iter(d["runs"]))),
            lambda d: d["runs"].update({"spark42-sql": "P"}),
            lambda d: d["runs"].update({"spark42-sql": "V" * len(self.cases)}),
        ]:
            data = copy.deepcopy(self.result)
            edit(data)
            with self.assertRaises(ValueError):
                snapshot.validate(data, self.cases)

    def test_no_rename_for_an_expected_error(self):
        data = copy.deepcopy(self.result)
        key = next(k for k in data["runs"] if k != "spark42-sql")
        i = next(i for i, case in enumerate(self.cases) if case[3])
        status = data["runs"][key]
        data["runs"][key] = status[:i] + "N" + status[i+1:]
        with self.assertRaisesRegex(ValueError, "Expected error"):
            snapshot.validate(data, self.cases)
