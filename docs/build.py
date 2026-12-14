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

# Instrument only the published guide and leaderboard. Leave the standalone
# snapshot and the CLI's self-contained sample report untouched.
site = root / "docs" / ".site"
analytics = (root / "docs" / "analytics.js").read_text(encoding="utf-8")
for path in [*site.rglob("index.html"), site / "leaderboard.html"]:
    html = path.read_text(encoding="utf-8")
    if "</head>" not in html or "cloud.umami.is/script.js" in html:
        raise SystemExit(f"Unexpected analytics insertion point in {path}")
    html = html.replace("</head>", f"<script>\n{analytics}</script>\n</head>", 1)
    path.write_text(html, encoding="utf-8")
