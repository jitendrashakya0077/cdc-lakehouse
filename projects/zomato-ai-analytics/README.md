# Local Food-Delivery Analytics + Review Intelligence

A small, offline educational data-engineering project. It loads fictional CSV fixtures into a local DuckDB file, validates and types the records, and builds daily city/SLA metrics plus deterministic review labels.

## Requirements

- Python 3.10 or newer
- DuckDB's Python package (the parent repository lists `duckdb>=1.1` in `requirements.txt`)
- The standard library is used for CSV handling, validation, keyword labeling, and tests; no project installation is needed.

The pipeline itself makes no network requests. If DuckDB is not installed in your active Python environment, install the repository's declared dependencies from the repository root before running it.

## Run from the repository root

```bash
python3 projects/zomato-ai-analytics/pipeline.py
```

The command creates or replaces `projects/zomato-ai-analytics/output/analytics.duckdb` and prints row counts. To choose a different local database path:

```bash
python3 projects/zomato-ai-analytics/pipeline.py \
  --database /tmp/food-analytics.duckdb
```

The default inputs are `data/orders.csv` and `data/reviews.csv` relative to this project. The CLI also accepts `--data-dir PATH` for a directory with those two CSV files.

## Tests

Run the standard-library `unittest` suite from the repository root:

```bash
python3 -m unittest discover -s projects/zomato-ai-analytics/tests -v
```

The tests use temporary DuckDB files and check table contents, aggregate calculations, repeatable keyword labels, and quality-check behavior. They do not require pytest.

## What gets built

- `raw_orders`, `raw_reviews`: CSV fields preserved as strings for traceability.
- `clean_orders`, `clean_reviews`: parsed and typed records. Rows with invalid required fields are excluded; the first valid row for a repeated ID is retained and later duplicates counted. Reviews without a clean matching order are excluded as orphans.
- `gold_daily_city_metrics`: one row per order date and city. Revenue includes delivered orders only; cancellations remain in order counts but contribute no revenue or delivery time. SLA means actual delivery minutes are less than or equal to the promised minutes. SLA rate uses delivered orders as its denominator.
- `gold_review_intelligence`: review date, city, restaurant, rating, heuristic sentiment/topic labels, and text.
- `data_quality_checks`: check outcomes for input presence, invalid rows, duplicate IDs, and orphan reviews. Failed checks are reported in the table; the pipeline does not silently treat them as passing.

For example, inspect the generated daily metrics with Python:

```bash
python3 -c "import duckdb; c=duckdb.connect('projects/zomato-ai-analytics/output/analytics.duckdb', read_only=True); print(c.sql('SELECT * FROM gold_daily_city_metrics ORDER BY order_date, city').df().to_string(index=False)); c.close()"
```

## Review-labeling note

Sentiment and topic assignments use small, fixed keyword lists, a word-boundary match, and a net positive/negative keyword count. Ties are neutral; unmatched topics are `general`. This is a deterministic **heuristic baseline, not an LLM**, and it does not understand negation, sarcasm, multilingual text, context, or changing vocabulary. Labels are for demonstrating a pipeline shape, not for business decisions or customer treatment.

## Data and limitations

All bundled orders, restaurant names, locations, reviews, amounts, and timestamps are invented sample data. They are not actual company or customer data. This miniature batch pipeline has no streaming/CDC ingestion, schema evolution, privacy controls, currency/tax handling, advanced late-arriving data logic, production observability, or deployment setup. The simple validation rules should be extended before adapting the pattern to real systems. Re-running the pipeline replaces the project's generated tables rather than incrementally merging data.

## Attribution and independence

This is an **independent implementation inspired by the high-level food-delivery analytics and review-intelligence concept** in [darshilparmar/zomato-ai-data-engineering-end-to-end-project](https://github.com/darshilparmar/zomato-ai-data-engineering-end-to-end-project). The upstream repository lists no license. **No upstream code, prose, assets, SQL, or data has been copied or reused**; this project uses original implementation and entirely synthetic fixtures.
