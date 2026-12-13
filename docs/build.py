"""Reproduce the SQLite example, then build the site with Zensical."""

from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
public = root / "docs" / "public"
subprocess.run([sys.executable, "-B", "leaderboard/snapshot.py"], cwd=root, check=True)
example = subprocess.run(
    [
        "cargo", "run", "--quiet", "--locked", "--", "run",
        "--case", "scalar.math.hex/01", "--ansi", "true", "--format", "html",
        "--", sys.executable, public / "sqlite_hex.py",
    ],
    cwd=root,
    stdout=subprocess.PIPE,
)
# A completed comparison with a mismatch exits with 1. A broken adapter exits with 2.
if example.returncode != 1 or b'"value_mismatch":1' not in example.stdout:
    raise SystemExit("Expected one SQLite value mismatch for hex(17)")
(public / "sample-report.html").write_bytes(example.stdout)
subprocess.run(["zensical", "build", "--strict", "-f", "docs/mkdocs.yml"], cwd=root, check=True)
