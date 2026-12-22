import csv
import sys
import tempfile
import unittest
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import DEFAULT_DATA_DIR, label_sentiment_and_topic, run_pipeline


class PipelineTests(unittest.TestCase):
    def test_end_to_end_tables_and_daily_metrics(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            database = Path(temp_dir) / "analytics.duckdb"
            quality = run_pipeline(DEFAULT_DATA_DIR, database)
            self.assertEqual(quality["orders_input"], 18)
            self.assertEqual(quality["orders_cleaned"], 18)
            self.assertEqual(quality["reviews_cleaned"], 15)
            self.assertEqual(quality["orphan_reviews"], 0)

            con = duckdb.connect(str(database), read_only=True)
            try:
                self.assertEqual(con.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0], 18)
                self.assertEqual(con.execute("SELECT COUNT(*) FROM clean_orders").fetchone()[0], 18)
                self.assertEqual(con.execute("SELECT COUNT(*) FROM gold_daily_city_metrics").fetchone()[0], 12)
                self.assertEqual(con.execute("SELECT COUNT(*) FROM gold_review_intelligence").fetchone()[0], 15)
                row = con.execute("""
                    SELECT total_orders, delivered_orders, cancelled_orders,
                           delivered_revenue, sla_met_orders, sla_met_rate
                    FROM gold_daily_city_metrics
                    WHERE order_date = DATE '2025-02-01' AND city = 'Mumbai'
                """).fetchone()
                self.assertEqual(row, (2, 2, 0, 680.00, 1, 0.5))
                cancellation = con.execute("""
                    SELECT total_orders, delivered_orders, cancelled_orders, delivered_revenue
                    FROM gold_daily_city_metrics
                    WHERE order_date = DATE '2025-02-01' AND city = 'Delhi'
                """).fetchone()
                self.assertEqual(cancellation, (2, 1, 1, 580.00))
                self.assertEqual(con.execute("SELECT COUNT(*) FROM data_quality_checks WHERE NOT passed").fetchone()[0], 0)
            finally:
                con.close()

    def test_keyword_baseline_is_deterministic(self):
        self.assertEqual(
            label_sentiment_and_topic("Delicious fresh food, but delivery was late"),
            ("positive", "food"),
        )
        self.assertEqual(label_sentiment_and_topic("Cold food and rude support")[0], "negative")
        self.assertEqual(label_sentiment_and_topic("Average meal, nothing special")[0], "neutral")

    def test_quality_checks_count_duplicate_invalid_and_orphan_rows(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            temp = Path(temp_dir)
            data_dir = temp / "data"
            data_dir.mkdir()
            for filename in ("orders.csv", "reviews.csv"):
                (data_dir / filename).write_bytes((DEFAULT_DATA_DIR / filename).read_bytes())

            with (data_dir / "orders.csv").open("a", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(["O1001", "2025-02-05 10:00:00", "Mumbai", "Duplicate", "100.00", "20", "19", "delivered"])
                writer.writerow(["O9998", "2025-02-05 10:00:00", "Mumbai", "Broken", "0", "20", "19", "delivered"])
            with (data_dir / "reviews.csv").open("a", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(["R9999", "O9999", "2025-02-05 11:00:00", "5", "Excellent meal"])

            database = temp / "dirty.duckdb"
            quality = run_pipeline(data_dir, database)
            self.assertEqual(quality["orders_input"], 20)
            self.assertEqual(quality["orders_cleaned"], 18)
            self.assertEqual(quality["duplicate_orders"], 1)
            self.assertEqual(quality["invalid_order_rows"], 1)
            self.assertEqual(quality["orphan_reviews"], 1)

            con = duckdb.connect(str(database), read_only=True)
            try:
                checks = dict(con.execute("SELECT check_name, passed FROM data_quality_checks").fetchall())
                self.assertFalse(checks["duplicate_orders"])
                self.assertFalse(checks["invalid_order_rows"])
                self.assertFalse(checks["orphan_reviews"])
            finally:
                con.close()


if __name__ == "__main__":
    unittest.main()
