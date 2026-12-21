"""Run the dbt project (models and data tests) against the local warehouse.

dbt runs in its own process: it holds the DuckDB file open while it lives, and
the next step needs the file.
"""

from __future__ import annotations

import os
import subprocess
import sys

from .config import DBT_DIR, Paths


def dbt_build(p: Paths, select: str | None = None) -> None:
    env = {**os.environ, "BIKEDEMAND_LAKE": str(p.home / "lake"), "BIKEDEMAND_WAREHOUSE": str(p.warehouse),
           "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    args = [sys.executable, "-c", "from dbt.cli.main import cli; cli()", "build",
            "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
            "--target-path", str(p.home / "dbt" / "target"), "--log-path", str(p.home / "dbt" / "logs")]
    if select:
        args += ["--select", select]
    if subprocess.run(args, env=env).returncode != 0:
        raise RuntimeError("dbt build failed: a model or a data test did not pass (see the log above)")
