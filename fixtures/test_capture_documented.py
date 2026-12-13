"""Verify the documented SQL inputs without running Spark."""

import json
import unittest

from capture_documented import HERE, fixture, request_for


class DocumentedCapture(unittest.TestCase):
    def test_inputs_reproduce_both_modes_in_the_packaged_fixture(self):
        queries = json.loads((HERE / "documented-queries.json").read_text(encoding="utf-8"))
        expected = (HERE / "references" / "4.2.0" / "documented.json").read_text(encoding="utf-8")
        observations = [
            {**case, "window_us": [1, 2]} for case in json.loads(expected)["cases"]
        ]
        self.assertEqual(fixture(request_for(queries), json.dumps(observations)), expected)

    def test_refuse_duplicate_ids_and_expected_answers_in_the_inputs(self):
        q = {"id": "q", "sql": "SELECT 1"}
        for invalid in ([], [q, q], [{**q, "error": "UNEXPECTED"}]):
            with self.subTest(queries=invalid), self.assertRaises(ValueError):
                request_for(invalid)

    def test_refuse_missing_extra_misordered_or_ambiguous_answers(self):
        request = request_for([{"id": "q", "sql": "SELECT 1 / 0"}])
        off = {"id": "q", "ansi": False, "result": {"types": ["double"], "rows": [[None]]}}
        on = {"id": "q", "ansi": True, "error": "DIVIDE_BY_ZERO", "types": ["double"]}
        for invalid in ([off], [off, on, on], [on, off], [off, {**on, "result": {}}]):
            with self.subTest(answers=invalid), self.assertRaises(ValueError):
                fixture(request, json.dumps(invalid))


if __name__ == "__main__":
    unittest.main()
