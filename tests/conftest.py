import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from cdc_lakehouse.pipeline import ingest  # noqa: E402


@pytest.fixture(scope="session")
def landing(tmp_path_factory):
    out = tmp_path_factory.mktemp("landing") / "landing"
    subprocess.run([sys.executable, str(REPO / "scripts" / "generate_changes.py"),
                    "--out", str(out)], check=True, capture_output=True)
    return out


@pytest.fixture
def lake(tmp_path, landing):
    root = tmp_path / "data"
    for batch in (1, 2, 3):
        ingest(root, landing / f"batch_{batch}.jsonl", f"batch_{batch}")
    return root


def q(root: Path, sql: str):
    con = duckdb.connect()
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def silver(root: Path, table: str) -> str:
    return f"read_parquet('{root / 'silver' / (table + '.parquet')}')"


def bronze(root: Path) -> str:
    return f"read_parquet('{root / 'bronze' / 'batch_id=*' / 'events.parquet'}')"
