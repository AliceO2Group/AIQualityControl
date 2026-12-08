"""
The SQL truth of a case: run `datasets/simple-lookups/sql/<case id>.sql` on the local Bookkeeping
MariaDB. Shared by run_evals.py and the dataset upload.
"""

import os
import re
import subprocess
from pathlib import Path

DATASET_DIR = Path(__file__).resolve().parent / "datasets" / "simple-lookups"
# Connection options (user, password, host) come from ~/.my.cnf, like any mariadb client call.
SQL_DB = os.environ.get("BK_SQL_DB", "bookkeeping")


def sql_truth(case_id: str) -> list[str]:
    """Every non-empty cell the case's SQL returns, as text. Raises ValueError when the file is
    missing or has no query yet, RuntimeError when mariadb fails."""
    path = DATASET_DIR / "sql" / f"{case_id}.sql"
    if not path.exists():
        raise ValueError(f"no SQL file sql/{path.name}")
    sql = path.read_text()
    if not re.sub(r"--[^\n]*", "", sql).strip():
        raise ValueError(f"sql/{path.name} has no query yet")
    done = subprocess.run(["mariadb", "--batch", "--raw", "--skip-column-names", SQL_DB],
                          input=sql, capture_output=True, text=True, timeout=120)
    if done.returncode:
        raise RuntimeError(done.stderr.strip())
    return [cell for line in done.stdout.splitlines() for cell in line.split("\t") if cell not in ("", "NULL")]
