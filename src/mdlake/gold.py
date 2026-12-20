"""Build gold tables with dbt.

Gold is SQL on top of silver. dbt-duckdb reads the silver Delta table directly, so this step
does not start Spark. The models live in `dbt/`.

Usage:
    uv run mdlake-gold
"""

import argparse
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = REPO_ROOT / "dbt"


def main() -> None:
    parser = argparse.ArgumentParser(description="Build gold models with dbt.")
    parser.add_argument(
        "--silver-path",
        default=os.environ.get("SILVER_PATH", str(REPO_ROOT / "data/lake/silver/trades")),
    )
    args = parser.parse_args()
    silver = Path(args.silver_path)
    if not silver.exists():
        raise SystemExit(f"Silver table {silver} does not exist. Run `uv run mdlake-silver`.")

    env = os.environ.copy()
    env["SILVER_PATH"] = str(silver.resolve())
    (REPO_ROOT / "data/warehouse").mkdir(parents=True, exist_ok=True)

    project_flags = ["--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    # `dbt deps` does not accept the path flags that `dbt build` does.
    commands = (
        ["dbt", "deps", *project_flags],
        [
            "dbt",
            "build",
            *project_flags,
            "--target-path",
            str(REPO_ROOT / "data/dbt/target"),
            "--log-path",
            str(REPO_ROOT / "data/dbt/logs"),
        ],
    )
    for command in commands:
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            env=env,
            check=False,
        )
        if result.returncode != 0:
            sys.exit(result.returncode)


if __name__ == "__main__":
    main()
