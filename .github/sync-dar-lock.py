"""Sync the local crate version without resolving DAR's standalone dependencies."""

import argparse
from pathlib import Path
import tomllib


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    package = tomllib.loads(Path("Cargo.toml").read_text(encoding="utf-8"))["package"]
    path = Path("leaderboard/adapters/dar/Cargo.lock")
    text = path.read_text(encoding="utf-8")
    name = package["name"]
    local, = (p for p in tomllib.loads(text)["package"] if p["name"] == name and "source" not in p)
    if local["version"] == package["version"]:
        return
    if args.check:
        raise SystemExit(f"{path} has a stale {name} version. Run python3 .github/sync-dar-lock.py")
    prefix = f'[[package]]\nname = "{name}"\nversion = '
    old = prefix + f'"{local["version"]}"'
    if text.count(old) != 1:
        raise SystemExit(f"Cannot identify the local {name} entry in {path}")
    path.write_text(text.replace(old, prefix + f'"{package["version"]}"'), encoding="utf-8")


if __name__ == "__main__":
    main()
