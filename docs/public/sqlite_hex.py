"""Run the documented hex(17) example using Python's built-in SQLite."""

import json
import sqlite3
import sys

request = json.load(sys.stdin)
db = sqlite3.connect(":memory:")
answers = []
for case in request["cases"]:
    reply = {"id": case["id"], "ansi": case["ansi"]}
    if case["id"] == "scalar.math.hex/01":
        value, = db.execute(case["sql"]).fetchone()
        reply["result"] = {"types": ["string"], "rows": [[value]]}
    else:
        reply["unsupported"] = "This example only handles hex(17)"
    answers.append(reply)
json.dump(answers, sys.stdout)
