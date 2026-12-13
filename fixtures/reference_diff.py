"""Compare reference snapshots by query inputs, independently of engine scores."""

from collections import Counter, defaultdict
from itertools import zip_longest
import json


def encoded(value):
    # JSON numeric values and booleans can otherwise compare equal in Python.
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def answer(case):
    if "error" in case:
        return {k: case[k] for k in ("error", "types") if k in case}
    if "result" in case:
        return case["result"]
    return {k: case[k] for k in ("schema", "rows")}


def is_unordered(name, case):
    return name == "documented" or case.get("unordered", False)


def signature(name, case, clocks):
    result = dict(answer(case))
    unordered = is_unordered(name, case)
    if "rows" in result and unordered:
        rows = result["rows"]
        if name == "documented" and case["id"] in clocks:
            # Keep type and shape differences, not the wall-clock reading.
            result["rows"] = [len(row) for row in rows]
        else:
            result["rows"] = sorted(rows, key=encoded)
    return encoded([unordered, result])


def group(suite):
    groups = defaultdict(list)
    ids = {}
    tables = encoded(suite["tables"])
    for case in suite["cases"]:
        key = (case["sql"], case["ansi"], tables, encoded(case.get("views", [])))
        groups[key].append(case)
        ids[case["id"], case["ansi"]] = case
    return groups, ids


def compare_suite(name, before, after, clocks):
    left, old_ids = group(before)
    right, new_ids = group(after)
    counts = Counter(unchanged=0, changed=0, added=0, removed=0)
    changes = []
    for key in sorted(left.keys() | right.keys()):
        # Multiple source files may contain the same query. Pair identical
        # answers first so reordering those files cannot create a difference.
        available = defaultdict(list)
        for case in right[key]:
            available[signature(name, case, clocks)].append(case)
        remaining = []
        for case in left[key]:
            matches = available.get(signature(name, case, clocks))
            if matches:
                matches.pop()
                counts["unchanged"] += 1
            else:
                remaining.append(case)
        others = [c for matches in available.values() for c in matches]
        for old, new in zip_longest(remaining, others):
            kind = "changed" if old and new else "added" if new else "removed"
            counts[kind] += 1
            row = {"kind": kind, "sql": key[0], "ansi": key[1],
                   "views": (old or new).get("views", [])}
            for label, item in (("before", old), ("after", new)):
                if item:
                    row[label] = {"id": item["id"], "unordered": is_unordered(name, item),
                                  "answer": answer(item)}
            changes.append(row)

    reused = [{"id": ident, "ansi": ansi, "before": old_ids[ident, ansi]["sql"],
               "after": new_ids[ident, ansi]["sql"]}
              for ident, ansi in sorted(old_ids.keys() & new_ids.keys())
              if old_ids[ident, ansi]["sql"] != new_ids[ident, ansi]["sql"]]
    result = {"counts": dict(counts), "changes": changes, "reused_ids": reused}
    if before["tables"] != after["tables"]:
        result["tables"] = {"before": before["tables"], "after": after["tables"]}
    return result


def compare_references(old, before, new, after, clocks):
    suites = {name: compare_suite(name, before[name], after[name], clocks) for name in before}
    total = Counter()
    for suite in suites.values():
        total.update(suite["counts"])
    return {"before": old, "after": new, "counts": dict(total), "suites": suites}


def summary(report):
    lines = [f"Spark {report['before']} -> {report['after']}",
             "Suite           Unchanged  Changed  Added  Removed  IDs with different SQL"]
    for name, suite in report["suites"].items():
        n = suite["counts"]
        lines.append(f"{name:<15} {n['unchanged']:9} {n['changed']:8} {n['added']:6} "
                     f"{n['removed']:8} {len(suite['reused_ids']):23}")
    lines.append("Use --format json for individual queries, views and answers.")
    return "\n".join(lines)
