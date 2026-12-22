import importlib.util
import json
import sys
from pathlib import Path

import duckdb
import pytest

PROJECT_DIR = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "youtube_trending_pipeline", PROJECT_DIR / "pipeline.py"
)
assert _spec is not None and _spec.loader is not None
pipeline = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = pipeline
_spec.loader.exec_module(pipeline)
DATA_DIR = PROJECT_DIR / "data"


def test_category_mapping_and_silver_normalization():
    categories = pipeline.load_category_map(DATA_DIR / "categories.json")
    rows = pipeline.load_and_validate_csv(DATA_DIR / "trending_videos.csv", categories)
    connection = duckdb.connect(":memory:")
    try:
        pipeline.build_tables(connection, rows, categories)
        assert connection.execute("SELECT COUNT(*) FROM silver_trending").fetchone()[0] == 6
        assert connection.execute(
            "SELECT category_name FROM silver_trending_enriched "
            "WHERE category_id = 'science' LIMIT 1"
        ).fetchone()[0] == "Science & Learning"
    finally:
        connection.close()


def test_gold_aggregates_and_zero_denominator_are_safe():
    categories = pipeline.load_category_map(DATA_DIR / "categories.json")
    rows = pipeline.load_and_validate_csv(DATA_DIR / "trending_videos.csv", categories)
    connection = duckdb.connect(":memory:")
    try:
        pipeline.build_tables(connection, rows, categories)
        us = connection.execute(
            "SELECT video_records, views, likes, comments, engagement_rate "
            "FROM gold_region WHERE region = 'US'"
        ).fetchone()
        assert us[:4] == (3, 2700, 201, 27)
        assert us[4] == pytest.approx(228 / 2700)
        zero = connection.execute(
            "SELECT engagement_rate FROM silver_trending_enriched "
            "WHERE video_id = 'vid-syn-003'"
        ).fetchone()[0]
        assert zero == 0.0
        ca_science = connection.execute(
            "SELECT views, engagement_rate FROM gold_region_category "
            "WHERE region = 'CA' AND category_id = 'science'"
        ).fetchone()
        assert ca_science == (0, 0.0)
    finally:
        connection.close()


def test_unknown_category_and_invalid_counts_are_rejected(tmp_path):
    mapping = {"known": "Known"}
    csv_path = tmp_path / "bad.csv"
    csv_path.write_text(
        "trending_date,region,video_id,title,category_id,views,likes,comments\n"
        "2026-01-01,US,x,title,unknown,1,1,0\n"
        "2026-01-01,CA,y,title,known,-1,0,0\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError) as error:
        pipeline.load_and_validate_csv(csv_path, mapping)
    assert "unknown category_id" in str(error.value)
    assert "views must be a non-negative integer" in str(error.value)


def test_duplicate_key_is_rejected(tmp_path):
    csv_path = tmp_path / "duplicate.csv"
    csv_path.write_text(
        "trending_date,region,video_id,title,category_id,views,likes,comments\n"
        "2026-01-01,US,x,title,known,1,1,0\n"
        "2026-01-01,US,x,title again,known,2,1,0\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="duplicate date/region/video"):
        pipeline.load_and_validate_csv(csv_path, {"known": "Known"})


def test_malformed_category_json_is_rejected(tmp_path):
    json_path = tmp_path / "bad.json"
    json_path.write_text(json.dumps(["not", "a", "mapping"]), encoding="utf-8")
    with pytest.raises(ValueError, match="non-empty JSON object"):
        pipeline.load_category_map(json_path)
