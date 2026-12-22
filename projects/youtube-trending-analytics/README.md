# Synthetic Regional Trending Analytics

A small, local educational data-engineering example. It turns a hand-authored synthetic CSV and a hand-authored category lookup into DuckDB silver and gold tables using Python's standard library and DuckDB.

## Requirements

Python 3.10+ and DuckDB 1.1+ are needed. DuckDB is already declared in the parent repository's `requirements.txt` and `pyproject.toml`; this project adds no package-install step and does not download data or call external services. Tests use the parent repository's declared pytest dependency.

From the repository root:

```bash
python3 projects/youtube-trending-analytics/pipeline.py
pytest -q projects/youtube-trending-analytics/tests
```

The default run writes `projects/youtube-trending-analytics/output/trending.duckdb`. To select another input or output while staying local:

```bash
python3 projects/youtube-trending-analytics/pipeline.py \
  --csv projects/youtube-trending-analytics/data/trending_videos.csv \
  --categories projects/youtube-trending-analytics/data/categories.json \
  --database projects/youtube-trending-analytics/output/demo.duckdb
```

Inspect the results with Python:

```bash
python3 - <<'PY'
import duckdb
con = duckdb.connect('projects/youtube-trending-analytics/output/trending.duckdb', read_only=True)
print(con.sql('SELECT * FROM gold_region_category').df())
con.close()
PY
```

## Data contract and tables

Input CSV columns are `trending_date` (ISO date), `region`, `video_id`, `title`, `category_id`, `views`, `likes`, and `comments`. Counts must be non-negative integers; required text values must not be blank; categories must exist in `categories.json`; and duplicate date/region/video keys are rejected. The pipeline rejects malformed inputs with line-numbered diagnostics rather than silently dropping rows.

- `silver_trending`: typed, trimmed video-level observations.
- `silver_trending_enriched`: silver observations joined to category names, with row-level engagement rate.
- `gold_region`: regional totals and engagement rate.
- `gold_region_category`: regional/category totals and engagement rate.

Engagement rate is `(likes + comments) / views`. When views are zero, the rate is `0.0` to avoid division by zero. Aggregates calculate the ratio from total engagement and total views, not the unweighted average of row rates.

## Limitations

All included records and titles are fictional, manually authored examples—not YouTube data and not estimates of actual platform performance. The dataset is intentionally tiny and covers only a few regions, dates, and categories. It does not model changes over time, deduplicate platform updates beyond the defined composite key, infer category metadata, or provide production-grade orchestration, schema evolution, observability, access control, or distributed processing. Output is a local DuckDB file; re-running replaces the materialized tables. Supply only data you are authorized to process.

## Attribution and independence

This project is an independent educational implementation inspired only by the high-level concept of analyzing regional video-trending metrics alongside category metadata in [the referenced upstream project](https://github.com/darshilparmar/dataengineering-youtube-analysis-project). No upstream code, prose, assets, or data were copied or reused. All project code, documentation, sample rows, titles, and category mappings here were independently authored for this adaptation.
