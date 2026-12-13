"""Run the other bundled Spark releases against each leaderboard reference.

    python3 leaderboard/spark_versions.py
    python3 leaderboard/spark_versions.py --reference 4.2.0 --runtime 4.3.0
"""

import argparse
from itertools import permutations
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import board
import snapshot


ROOT = Path(__file__).resolve().parents[1]


def pairs(versions, reference=None, runtime=None):
    return [(ref, engine) for ref, engine in permutations(versions, 2)
            if reference in (None, ref) and runtime in (None, engine)]


def run_pair(reference, runtime, output):
    version = reference.version
    if runtime not in board.VERSIONS or runtime == version:
        raise ValueError(f"Expected another bundled Spark release, got {runtime}")
    command = [
        "cargo", "run", "--quiet", "--locked", "--manifest-path", str(ROOT / "Cargo.toml"),
        "--", "run", "--spark-version", version, "--inputs", "sql", "--profile", "full",
        "--format", "html", "--", "uv", "run", "--no-project", "--python", "3.12",
        "--with", f"pyspark=={runtime}", "python", "-I", str(ROOT / "adapters/run_pyspark.py"),
        "--runtime", runtime,
    ]
    folder = output / version / runtime
    folder.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=folder) as tmp:
        report = Path(tmp) / "report.html"
        with report.open("wb") as stream:
            result = subprocess.run(command, cwd=tmp, stdout=stream,
                                    env=dict(os.environ, TZ="UTC", SPARK_LOCAL_IP="127.0.0.1"))
        # Exit 1 is an ordinary mismatch. Validate the complete report either way.
        if result.returncode not in (0, 1):
            result.check_returncode()
        status, counts = snapshot.score_report(report, "sql", reference, snapshot.case_list(reference))
        if "R" in status or "W" in status:
            raise ValueError(f"Runner error or timeout comparing Spark {runtime} with {version}")
        report.replace(folder / report.name)
    return status, counts


def main():
    cli = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    cli.add_argument("--reference", choices=board.VERSIONS, help="Select the SQL and expected answers")
    cli.add_argument("--runtime", choices=board.VERSIONS, help="Select the Spark engine under test")
    cli.add_argument("--out", type=Path, default=ROOT / "target" / "spark-versions",
                     help="Write REF/RUNTIME/report.html under this directory")
    args = cli.parse_args()
    selected = pairs(board.VERSIONS, args.reference, args.runtime)
    if not selected:
        cli.error("Choose distinct Spark releases. Use the reference command for a self-check.")
    for version, runtime in selected:
        print(f"Spark {runtime} against {version}", flush=True)
        _, counts = run_pair(board.Reference(version), runtime, args.out)
        print(f"Data {counts['data'] / counts['rows']:.2%}  "
              f"Schema {counts['schema'] / counts['rows']:.2%}  "
              f"Full {counts['passed'] / counts['total']:.2%}  "
              f"{args.out / version / runtime / 'report.html'}", flush=True)


if __name__ == "__main__":
    main()
