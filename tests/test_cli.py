"""Exit codes: 0 good, 1 bad state, and a loud failure when the state is broken."""
from pathlib import Path

from cdc_lakehouse.cli import main


def test_verify_passes_on_a_healthy_lake(lake):
    assert main(["verify", "--root", str(lake)]) == 0


def test_verify_fails_when_a_silver_table_is_missing(lake):
    (lake / "silver" / "products.parquet").unlink()
    assert main(["verify", "--root", str(lake)]) == 1


def test_verify_fails_when_gold_is_stale(lake):
    (lake / "gold" / "fct_orders.parquet").unlink()
    assert main(["verify", "--root", str(lake)]) == 1
