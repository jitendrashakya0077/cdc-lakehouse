#!/usr/bin/env python3
"""Build a tiny synthetic regional video-trending analytics lakehouse."""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any

try:
    import duckdb
except ImportError as exc:  # pragma: no cover - depends on environment setup
    raise SystemExit(
        "DuckDB is required. It is declared by the parent repository in requirements.txt; "
        "install the repository's declared dependencies before running this script."
    ) from exc

PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_CSV = PROJECT_DIR / "data" / "trending_videos.csv"
DEFAULT_CATEGORIES = PROJECT_DIR / "data" / "categories.json"
DEFAULT_DATABASE = PROJECT_DIR / "output" / "trending.duckdb"
REQUIRED_COLUMNS = {
    "trending_date",
    "region",
    "video_id",
    "title",
    "category_id",
    "views",
    "likes",
    "comments",
}
COUNT_COLUMNS = ("views", "likes", "comments")


def load_category_map(path: Path) -> dict[str, str]:
    """Read category ID-to-name mappings from a JSON object."""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read category map {path}: {exc}") from exc
    if not isinstance(payload, dict) or not payload:
        raise ValueError("Category map must be a non-empty JSON object of IDs to names")

    result: dict[str, str] = {}
    for key, value in payload.items():
        category_id = str(key).strip()
        name = value.strip() if isinstance(value, str) else ""
        if not category_id or not name:
            raise ValueError("Category map IDs and names must be non-empty strings")
        result[category_id] = name
    return result


def load_and_validate_csv(
    path: Path, category_map: dict[str, str]
) -> list[dict[str, Any]]:
    """Read CSV records, enforce the data contract, and return typed values."""
    try:
        handle = path.open("r", encoding="utf-8-sig", newline="")
    except OSError as exc:
        raise ValueError(f"Cannot read input CSV {path}: {exc}") from exc

    with handle:
        reader = csv.DictReader(handle)
        columns = set(reader.fieldnames or [])
        missing = sorted(REQUIRED_COLUMNS - columns)
        if missing:
            raise ValueError(f"CSV is missing required columns: {', '.join(missing)}")

        rows: list[dict[str, Any]] = []
        errors: list[str] = []
        seen: set[tuple[str, str, str]] = set()
        for line_number, raw in enumerate(reader, start=2):
            if None in raw:
                errors.append(f"line {line_number}: too many CSV fields")
                continue
            row = {key: (value or "").strip() for key, value in raw.items()}
            required_text = ("trending_date", "region", "video_id", "title", "category_id")
            empty = [field for field in required_text if not row[field]]
            if empty:
                errors.append(f"line {line_number}: empty required field(s): {', '.join(empty)}")
                continue
            try:
                trending_date = date.fromisoformat(row["trending_date"])
            except ValueError:
                errors.append(f"line {line_number}: trending_date must be YYYY-MM-DD")
                continue

            counts: dict[str, int] = {}
            invalid_count = False
            for field in COUNT_COLUMNS:
                try:
                    number = int(row[field])
                    if number < 0:
                        raise ValueError
                    counts[field] = number
                except ValueError:
                    errors.append(f"line {line_number}: {field} must be a non-negative integer")
                    invalid_count = True
            category_id = row["category_id"]
            invalid_category = category_id not in category_map
            if invalid_category:
                errors.append(f"line {line_number}: unknown category_id {category_id!r}")
            if invalid_count or invalid_category:
                continue
            key = (trending_date.isoformat(), row["region"], row["video_id"])
            if key in seen:
                errors.append(f"line {line_number}: duplicate date/region/video record {key}")
                continue
            seen.add(key)
            rows.append(
                {
                    "trending_date": trending_date,
                    "region": row["region"],
                    "video_id": row["video_id"],
                    "title": row["title"],
                    "category_id": category_id,
                    **counts,
                }
            )

        if not rows and not errors:
            errors.append("CSV contains no data rows")
        if errors:
            raise ValueError("Input validation failed:\n- " + "\n- ".join(errors))
        return rows


def build_tables(
    connection: duckdb.DuckDBPyConnection,
    rows: list[dict[str, Any]],
    category_map: dict[str, str],
) -> None:
    """Build silver detail and gold regional/category summary tables."""
    connection.execute(
        """CREATE OR REPLACE TEMP TABLE input_rows (
               trending_date DATE, region VARCHAR, video_id VARCHAR, title VARCHAR,
               category_id VARCHAR, views BIGINT, likes BIGINT, comments BIGINT
           )"""
    )
    connection.executemany(
        "INSERT INTO input_rows VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                row["trending_date"], row["region"], row["video_id"], row["title"],
                row["category_id"], row["views"], row["likes"], row["comments"],
            )
            for row in rows
        ],
    )
    connection.execute(
        "CREATE OR REPLACE TEMP TABLE category_mapping_input "
        "(category_id VARCHAR, category_name VARCHAR)"
    )
    connection.executemany(
        "INSERT INTO category_mapping_input VALUES (?, ?)",
        list(category_map.items()),
    )
    connection.execute(
        """CREATE OR REPLACE TABLE silver_trending AS
           SELECT CAST(trending_date AS DATE) AS trending_date,
                  TRIM(region) AS region,
                  TRIM(video_id) AS video_id,
                  TRIM(title) AS title,
                  TRIM(category_id) AS category_id,
                  views::BIGINT AS views,
                  likes::BIGINT AS likes,
                  comments::BIGINT AS comments
           FROM input_rows"""
    )
    connection.execute(
        """CREATE OR REPLACE TABLE silver_trending_enriched AS
           SELECT s.*, c.category_name,
                  CASE WHEN s.views = 0 THEN 0.0
                       ELSE (s.likes + s.comments)::DOUBLE / s.views END AS engagement_rate
           FROM silver_trending AS s
           INNER JOIN category_mapping_input AS c USING (category_id)"""
    )
    connection.execute(
        """CREATE OR REPLACE TABLE gold_region AS
           SELECT region, COUNT(*)::BIGINT AS video_records,
                  SUM(views)::BIGINT AS views,
                  SUM(likes)::BIGINT AS likes,
                  SUM(comments)::BIGINT AS comments,
                  CASE WHEN SUM(views) = 0 THEN 0.0
                       ELSE (SUM(likes) + SUM(comments))::DOUBLE / SUM(views) END AS engagement_rate
           FROM silver_trending_enriched
           GROUP BY region
           ORDER BY region"""
    )
    connection.execute(
        """CREATE OR REPLACE TABLE gold_region_category AS
           SELECT region, category_id, category_name,
                  COUNT(*)::BIGINT AS video_records,
                  SUM(views)::BIGINT AS views,
                  SUM(likes)::BIGINT AS likes,
                  SUM(comments)::BIGINT AS comments,
                  CASE WHEN SUM(views) = 0 THEN 0.0
                       ELSE (SUM(likes) + SUM(comments))::DOUBLE / SUM(views) END AS engagement_rate
           FROM silver_trending_enriched
           GROUP BY region, category_id, category_name
           ORDER BY region, category_id"""
    )


def run_pipeline(csv_path: Path, categories_path: Path, database_path: Path) -> Path:
    """Validate inputs, materialize tables in a DuckDB file, and return its path."""
    categories = load_category_map(categories_path)
    rows = load_and_validate_csv(csv_path, categories)
    database_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(database_path)) as connection:
        build_tables(connection, rows, categories)
    return database_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV, help="synthetic trending CSV")
    parser.add_argument("--categories", type=Path, default=DEFAULT_CATEGORIES, help="category JSON map")
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE, help="output DuckDB file")
    args = parser.parse_args(argv)
    try:
        output = run_pipeline(args.csv, args.categories, args.database)
    except (ValueError, duckdb.Error) as exc:
        print(f"Pipeline failed: {exc}", file=sys.stderr)
        return 1
    print(f"Built DuckDB lakehouse: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
