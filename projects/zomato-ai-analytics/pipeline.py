"""Small offline food-delivery analytics pipeline built on Python and DuckDB.

The review labels are a deterministic keyword heuristic, not an LLM or a
production sentiment model. All bundled input data is synthetic.
"""

from __future__ import annotations

import argparse
import csv
import re
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import duckdb

PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = PROJECT_DIR / "data"
DEFAULT_DATABASE = PROJECT_DIR / "output" / "analytics.duckdb"

ORDER_COLUMNS = (
    "order_id", "order_ts", "city", "restaurant", "order_value",
    "promised_delivery_min", "actual_delivery_min", "status",
)
REVIEW_COLUMNS = ("review_id", "order_id", "review_ts", "rating", "review_text")

POSITIVE_KEYWORDS = ("good", "great", "excellent", "delicious", "tasty", "fresh", "friendly", "fast", "quick", "value")
NEGATIVE_KEYWORDS = ("bad", "bland", "cold", "soggy", "late", "slow", "rude", "poor", "expensive")
TOPIC_KEYWORDS = {
    "food": ("food", "meal", "flavor", "delicious", "tasty", "fresh", "bland", "cold", "soggy", "portion"),
    "delivery": ("delivery", "delivered", "rider", "arrived", "late", "slow", "fast", "quick"),
    "service": ("service", "support", "staff", "friendly", "polite", "rude"),
    "value": ("value", "price", "expensive", "cheap", "worth"),
}


def _read_csv(path: Path, expected_columns: Iterable[str]) -> list[dict[str, str]]:
    """Read a fixture as strings, rejecting missing or unexpected headers."""
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or tuple(reader.fieldnames) != tuple(expected_columns):
            raise ValueError(
                f"Unexpected CSV header in {path}: expected {tuple(expected_columns)}, "
                f"got {tuple(reader.fieldnames or ())}"
            )
        rows = []
        for row in reader:
            if None in row:
                raise ValueError(f"Too many CSV fields in {path}")
            rows.append({key: (value or "").strip() for key, value in row.items()})
        return rows


def _parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value)


def label_sentiment_and_topic(text: str) -> tuple[str, str]:
    """Return deterministic keyword labels; this is a deliberately simple baseline."""
    normalized = text.casefold()

    def hits(words: Iterable[str]) -> int:
        return sum(
            len(re.findall(r"\b" + re.escape(word) + r"\b", normalized))
            for word in words
        )

    score = hits(POSITIVE_KEYWORDS) - hits(NEGATIVE_KEYWORDS)
    sentiment = "positive" if score > 0 else "negative" if score < 0 else "neutral"

    topic_scores = {topic: hits(words) for topic, words in TOPIC_KEYWORDS.items()}
    best_score = max(topic_scores.values(), default=0)
    topic = next((name for name, score in topic_scores.items() if score == best_score and score > 0), "general")
    return sentiment, topic


def _clean_orders(rows: list[dict[str, str]]) -> tuple[list[tuple[Any, ...]], int, int]:
    cleaned: list[tuple[Any, ...]] = []
    invalid_rows = 0
    duplicates = 0
    seen_ids: set[str] = set()

    for row in rows:
        try:
            order_id = row["order_id"]
            if not order_id or order_id in seen_ids:
                if order_id and order_id in seen_ids:
                    duplicates += 1
                else:
                    invalid_rows += 1
                continue
            order_ts = _parse_timestamp(row["order_ts"])
            city, restaurant = row["city"], row["restaurant"]
            order_value = float(row["order_value"])
            promised = int(row["promised_delivery_min"])
            status = row["status"].casefold()
            actual = int(row["actual_delivery_min"]) if row["actual_delivery_min"] else None
            if not city or not restaurant or order_value <= 0 or promised <= 0:
                raise ValueError("missing dimension or non-positive amount/promise")
            if status not in {"delivered", "cancelled"}:
                raise ValueError("unsupported status")
            if (status == "delivered" and (actual is None or actual <= 0)) or (status == "cancelled" and actual is not None):
                raise ValueError("actual delivery time is inconsistent with status")
        except (KeyError, TypeError, ValueError, OverflowError):
            invalid_rows += 1
            continue

        seen_ids.add(order_id)
        cleaned.append((order_id, order_ts, city, restaurant, order_value, promised, actual, status))

    return cleaned, invalid_rows, duplicates


def _clean_reviews(
    rows: list[dict[str, str]], valid_order_ids: set[str]
) -> tuple[list[tuple[Any, ...]], int, int, int]:
    cleaned: list[tuple[Any, ...]] = []
    invalid_rows = 0
    duplicates = 0
    orphan_rows = 0
    seen_ids: set[str] = set()

    for row in rows:
        try:
            review_id, order_id = row["review_id"], row["order_id"]
            if not review_id or review_id in seen_ids:
                if review_id and review_id in seen_ids:
                    duplicates += 1
                else:
                    invalid_rows += 1
                continue
            review_ts = _parse_timestamp(row["review_ts"])
            rating = int(row["rating"])
            review_text = row["review_text"].strip()
            if not 1 <= rating <= 5 or not review_text:
                raise ValueError("rating must be 1–5 and review text must be non-empty")
        except (KeyError, TypeError, ValueError, OverflowError):
            invalid_rows += 1
            continue

        seen_ids.add(review_id)
        if order_id not in valid_order_ids:
            orphan_rows += 1
            continue
        sentiment, topic = label_sentiment_and_topic(review_text)
        cleaned.append((review_id, order_id, review_ts, rating, review_text, sentiment, topic))

    return cleaned, invalid_rows, duplicates, orphan_rows


def run_pipeline(data_dir: str | Path = DEFAULT_DATA_DIR, database_path: str | Path = DEFAULT_DATABASE) -> dict[str, int]:
    """Build raw, clean, quality, and gold tables; return row-level QA counts."""
    data_dir = Path(data_dir)
    database_path = Path(database_path)
    if str(database_path) != ":memory:":
        database_path.parent.mkdir(parents=True, exist_ok=True)

    raw_orders = _read_csv(data_dir / "orders.csv", ORDER_COLUMNS)
    raw_reviews = _read_csv(data_dir / "reviews.csv", REVIEW_COLUMNS)
    clean_orders, invalid_order_rows, duplicate_orders = _clean_orders(raw_orders)
    valid_order_ids = {row[0] for row in clean_orders}
    clean_reviews, invalid_review_rows, duplicate_reviews, orphan_reviews = _clean_reviews(raw_reviews, valid_order_ids)

    con = duckdb.connect(str(database_path))
    try:
        con.execute("BEGIN TRANSACTION")
        for table in (
            "raw_orders", "raw_reviews", "clean_orders", "clean_reviews",
            "gold_daily_city_metrics", "gold_review_intelligence", "data_quality_checks",
        ):
            con.execute(f"DROP TABLE IF EXISTS {table}")

        con.execute("""
            CREATE TABLE raw_orders (
                order_id VARCHAR, order_ts VARCHAR, city VARCHAR, restaurant VARCHAR,
                order_value VARCHAR, promised_delivery_min VARCHAR,
                actual_delivery_min VARCHAR, status VARCHAR
            )
        """)
        con.execute("""
            CREATE TABLE raw_reviews (
                review_id VARCHAR, order_id VARCHAR, review_ts VARCHAR,
                rating VARCHAR, review_text VARCHAR
            )
        """)
        con.executemany(
            "INSERT INTO raw_orders VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [tuple(row[column] for column in ORDER_COLUMNS) for row in raw_orders],
        )
        con.executemany(
            "INSERT INTO raw_reviews VALUES (?, ?, ?, ?, ?)",
            [tuple(row[column] for column in REVIEW_COLUMNS) for row in raw_reviews],
        )

        con.execute("""
            CREATE TABLE clean_orders (
                order_id VARCHAR PRIMARY KEY, order_ts TIMESTAMP, city VARCHAR,
                restaurant VARCHAR, order_value DECIMAL(12,2),
                promised_delivery_min INTEGER, actual_delivery_min INTEGER, status VARCHAR
            )
        """)
        con.execute("""
            CREATE TABLE clean_reviews (
                review_id VARCHAR PRIMARY KEY, order_id VARCHAR, review_ts TIMESTAMP,
                rating INTEGER, review_text VARCHAR, sentiment VARCHAR, topic VARCHAR
            )
        """)
        if clean_orders:
            con.executemany("INSERT INTO clean_orders VALUES (?, ?, ?, ?, ?, ?, ?, ?)", clean_orders)
        if clean_reviews:
            con.executemany("INSERT INTO clean_reviews VALUES (?, ?, ?, ?, ?, ?, ?)", clean_reviews)

        con.execute("""
            CREATE TABLE gold_daily_city_metrics AS
            SELECT
                CAST(order_ts AS DATE) AS order_date,
                city,
                COUNT(*) AS total_orders,
                COUNT(*) FILTER (WHERE status = 'delivered') AS delivered_orders,
                COUNT(*) FILTER (WHERE status = 'cancelled') AS cancelled_orders,
                CAST(SUM(CASE WHEN status = 'delivered' THEN order_value ELSE 0 END) AS DECIMAL(14,2)) AS delivered_revenue,
                ROUND(AVG(actual_delivery_min) FILTER (WHERE status = 'delivered'), 2) AS avg_delivery_minutes,
                COUNT(*) FILTER (WHERE status = 'delivered' AND actual_delivery_min <= promised_delivery_min) AS sla_met_orders,
                COALESCE(ROUND(
                    COUNT(*) FILTER (WHERE status = 'delivered' AND actual_delivery_min <= promised_delivery_min)::DOUBLE
                    / NULLIF(COUNT(*) FILTER (WHERE status = 'delivered'), 0), 4
                ), 0.0) AS sla_met_rate
            FROM clean_orders
            GROUP BY CAST(order_ts AS DATE), city
            ORDER BY order_date, city
        """)
        con.execute("""
            CREATE TABLE gold_review_intelligence AS
            SELECT r.review_id, r.order_id, CAST(r.review_ts AS DATE) AS review_date,
                   o.city, o.restaurant, r.rating, r.sentiment, r.topic, r.review_text
            FROM clean_reviews AS r
            JOIN clean_orders AS o USING (order_id)
            ORDER BY review_date, r.review_id
        """)

        quality = {
            "orders_input": len(raw_orders),
            "orders_cleaned": len(clean_orders),
            "invalid_order_rows": invalid_order_rows,
            "duplicate_orders": duplicate_orders,
            "reviews_input": len(raw_reviews),
            "reviews_cleaned": len(clean_reviews),
            "invalid_review_rows": invalid_review_rows,
            "duplicate_reviews": duplicate_reviews,
            "orphan_reviews": orphan_reviews,
        }
        checks = [
            ("orders_present", quality["orders_input"], quality["orders_input"] > 0, "At least one input order row"),
            ("invalid_order_rows", invalid_order_rows, invalid_order_rows == 0, "Rows rejected for missing or invalid order fields"),
            ("duplicate_orders", duplicate_orders, duplicate_orders == 0, "Repeated order IDs after first valid row"),
            ("invalid_review_rows", invalid_review_rows, invalid_review_rows == 0, "Rows rejected for invalid review fields"),
            ("duplicate_reviews", duplicate_reviews, duplicate_reviews == 0, "Repeated review IDs after first valid row"),
            ("orphan_reviews", orphan_reviews, orphan_reviews == 0, "Valid reviews with no clean matching order"),
        ]
        con.execute("CREATE TABLE data_quality_checks (check_name VARCHAR, rows_observed BIGINT, passed BOOLEAN, detail VARCHAR)")
        con.executemany("INSERT INTO data_quality_checks VALUES (?, ?, ?, ?)", checks)
        con.execute("COMMIT")
        return quality
    except Exception:
        con.execute("ROLLBACK")
        raise
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local synthetic food-delivery analytics pipeline.")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR, help="Folder containing orders.csv and reviews.csv")
    parser.add_argument("--database", type=Path, default=DEFAULT_DATABASE, help="DuckDB output file (default: output/analytics.duckdb)")
    args = parser.parse_args()
    quality = run_pipeline(args.data_dir, args.database)
    print(f"Built DuckDB lakehouse at: {args.database}")
    print("Row counts: " + ", ".join(f"{key}={value}" for key, value in quality.items()))
    print("Tables: raw_orders, raw_reviews, clean_orders, clean_reviews, gold_daily_city_metrics, gold_review_intelligence, data_quality_checks")


if __name__ == "__main__":
    main()
