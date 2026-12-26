#!/usr/bin/env python3
"""Run the dispatch race test and the HTTP simulator from one command."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base-url",
        default=os.environ.get("BASE_URL", "http://localhost:8000"),
    )
    parser.add_argument("--riders", type=int, default=15)
    parser.add_argument("--orders", type=int, default=60)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="")
    args = parser.parse_args()

    print("== race tests ==", flush=True)
    race = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "tests/test_dispatch_race.py"],
        cwd=ROOT,
    )
    if race.returncode != 0:
        return race.returncode

    print("== simulator ==", flush=True)
    cmd = [
        sys.executable,
        "scripts/simulate.py",
        "--base-url",
        args.base_url,
        "--riders",
        str(args.riders),
        "--orders",
        str(args.orders),
        "--capacity",
        str(args.capacity),
    ]
    if args.webhook_secret:
        cmd += ["--webhook-secret", args.webhook_secret]
    sim = subprocess.run(cmd, cwd=ROOT)
    return sim.returncode


if __name__ == "__main__":
    raise SystemExit(main())
