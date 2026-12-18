"""Replays and out-of-order batches must land on the same state."""
import json

from cdc_lakehouse.pipeline import checksums, ingest, rebuild
from conftest import q, silver


def test_reingesting_the_same_batch_changes_nothing(lake, landing):
    before = checksums(lake)
    ingest(lake, landing / "batch_3.jsonl", "batch_3")
    assert checksums(lake) == before


def test_replaying_everything_from_bronze_changes_nothing(lake, landing):
    before = checksums(lake)
    ingest(lake, landing / "batch_3.jsonl", "batch_3", use_checkpoint=False)
    assert checksums(lake) == before


def test_rebuild_matches_the_incremental_build(lake):
    before = checksums(lake)
    rebuild(lake)
    assert checksums(lake) == before


def test_file_order_does_not_matter(tmp_path, landing):
    shuffled = tmp_path / "shuffled"
    sorted_root = tmp_path / "sorted"
    for batch in (1, 2, 3):
        ingest(shuffled, landing / f"batch_{batch}.jsonl", f"batch_{batch}")

    # Same events, written in log order instead of the shuffled order.
    ordered_dir = tmp_path / "ordered"
    ordered_dir.mkdir()
    for batch in (1, 2, 3):
        lines = [json.loads(line) for line in
                 (landing / f"batch_{batch}.jsonl").read_text().splitlines() if line.strip()]
        valid = [e for e in lines if "lsn" in e]
        valid.sort(key=lambda e: e["lsn"])
        path = ordered_dir / f"batch_{batch}.jsonl"
        path.write_text("\n".join(json.dumps(e) for e in valid) + "\n")
        ingest(sorted_root, path, f"batch_{batch}")

    assert checksums(shuffled) == checksums(sorted_root)
