#!/usr/bin/env python3
"""Generate deterministic dataset and seed PostgreSQL capstone DB idempotently."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=int(os.environ.get("DATA_SEED", "282026")))
    args = parser.parse_args()

    out_dir = ROOT / "data" / "generated"
    subprocess.run(
        [sys.executable, str(ROOT / "services" / "datagen" / "generate.py"), "--seed", str(args.seed), "--out-dir", str(out_dir)],
        check=True,
    )

    seed_sql = (out_dir / "seed.sql").read_bytes()
    proc = subprocess.run(
        ["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "capstone"],
        input=seed_sql,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        print(proc.stderr.decode("utf-8", errors="replace"), file=sys.stderr)
        return proc.returncode
    print("[seed-db] Seeded PostgreSQL capstone DB successfully (idempotent).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
