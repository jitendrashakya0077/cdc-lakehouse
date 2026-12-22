# cdc-lakehouse: change data capture into bronze, silver and gold

A local lakehouse that takes a stream of database change events and turns them
into current-state tables and business marts. The hard parts are the ones that
usually get skipped: deletes, out-of-order events, replays, and rebuilding the
whole thing from the raw log.

Everything runs on DuckDB and Parquet on a laptop. No Kafka, no cloud account, no
Spark cluster. The README says exactly what a real deployment adds and what this
version cannot do.

```
landing/batch_*.jsonl      Debezium-shaped change events (c / u / d / r)
      |
      v
bronze/batch_id=*/events.parquet     append-only, raw, nothing deduplicated
      |
      v   merge ordered by lsn, latest event per key wins
silver/customers|products|orders.parquet    current state, with tombstones
      |
      v
gold/dim_customer.parquet, gold/fct_orders.parquet,
gold/revenue_daily/order_date=*/part.parquet
```

## Run it

```
pip install -e .
python -m cdc_lakehouse demo
```

The demo generates three batches of synthetic change events, ingests them one at
a time, then rebuilds everything from bronze and compares the two states.

```
== ingest batch_3.jsonl
   silver.customers  rows=120   deleted=7
   silver.orders     rows=600   deleted=8
   gold: dim_customer=113, fct_orders=592, revenue_daily=41
   rejected 1 events: [{'line': 76, 'reason': 'missing field: key', ...}]

== incremental state vs rebuilt state
   identical  gold.dim_customer        rows=113
   identical  gold.fct_orders          rows=592
   identical  gold.revenue_daily       rows=41
   identical  silver.customers         rows=120
   identical  silver.orders            rows=600
   identical  silver.products          rows=40

== verify
   13 passed, 0 failed
```

`pytest -q` runs 23 tests: the event contract, the merge, deletes and revivals,
replay idempotency, out-of-order batches, rebuild equivalence, gold behaviour,
and the CLI exit codes.

## Added project examples

Two independent local DuckDB examples are included under `projects/`. They use
synthetic data only and do not require cloud accounts or API credentials:

- [Food-delivery analytics and review intelligence](projects/zomato-ai-analytics/README.md)
  builds raw, clean, and gold tables, daily city/SLA metrics, and deterministic
  keyword-based review labels (a heuristic, not an LLM).
- [Regional video-trending analytics](projects/youtube-trending-analytics/README.md)
  validates regional video metrics and category mappings, then builds regional
  and category aggregates with zero-safe engagement rates.

These are original adaptations inspired by the linked upstream project concepts.
The upstream repositories list no license; no upstream code, prose, assets, or
data were copied. Each project README includes attribution, limitations, and
standalone run/test instructions. Run their tests with:

```bash
python3 -m unittest discover -s projects/zomato-ai-analytics/tests -v
pytest -q projects/youtube-trending-analytics/tests
```

## Design decisions and what each one costs

### Bronze is append-only and dumb

Every event is kept exactly as it arrived, with the batch id and ingestion time.
Nothing is deduplicated or cleaned there. That is what makes a rebuild possible:
if the merge logic is wrong, you fix it and replay, and you never have to ask the
source system for history it may not keep.

Cost: bronze grows with every replay, and a re-ingested batch is stored twice.
That is deliberate. Silver deduplicates by `event_id`, so a double-landed batch
changes nothing downstream, which is the property that matters.

### Ordering is by log sequence number, not by arrival

The merge takes the latest event per key ordered by `lsn desc, ts_ms desc,
event_id desc`. Batch 3 in the demo is written with its lines shuffled, and the
tests prove a shuffled batch and a sorted batch produce byte-identical silver
tables. Arrival order is an artifact of your network; `lsn` is the truth about
what happened first.

Cost: it assumes the source gives you a monotonically increasing sequence number
per key space. Not every CDC tool does; without one you need a per-row version
column or a source timestamp you can trust.

### Deletes are tombstones, not removals

A delete sets `_is_deleted` true and keeps the row. Gold filters it out. Two
things follow: a delete followed by a re-insert of the same key works without
special casing, and "why is this order missing" has an answer in the data
instead of a shrug.

Cost: silver carries dead rows forever, and every query has to remember the
filter. Gold is where that filter lives, once, and `verify` fails if a deleted
order ever reaches the fact table.

### Gold is rebuilt, not merged

Silver is merged incrementally because that is where the cost is. Gold is small
enough to rebuild from silver on every run, which removes a whole class of bug:
there is no gold state to drift out of sync.

Cost: at a size where gold stops being small, this becomes the thing you change
first. The alternative is incremental gold with its own merge and its own
correctness tests.

### An order can outlive its customer

Deleting a customer does not delete their orders. The fact table keeps those
orders with `customer_missing` true, and `verify` checks that every missing
customer is missing because of a recorded tombstone, not because a join broke.
Dropping the orders would quietly change historical revenue.

### Bad events are quarantined, not fatal

One malformed line does not fail a batch. The batch lands, the bad line is
reported with its line number and reason, and the rest of the data is usable.
The alternative, failing the whole batch, means one broken producer event stops
every downstream table.

Cost: the quarantine list is printed and then dropped. In production it belongs
in a dead-letter table with an alert, or nobody will ever look at it.

### The schema lives in code

Column names and types are one dictionary in `events.py`. Every layer derives
from it, so adding a column is one edit.

Cost: a schema change is a code change and a deploy. A schema registry, or
schema-on-read with a versioned envelope, is the production answer.

## What is deliberately imperfect

- **The silver write is rename-atomic, not transaction-atomic.** One Parquet file
  per table, written to a temp path and renamed. A crash between two tables
  leaves silver half-updated. Fixing it needs a table format with transactions
  (Delta or Iceberg), which is exactly the upgrade this design points at.
- **No compaction.** Bronze is one file per batch, and every merge reads all of
  them. A hundred batches means a hundred file opens per run.
- **The checkpoint is a JSON file, not a transactional offset store.** If the
  process dies after the merge but before the checkpoint is written, the next run
  replays a batch it already applied. The merge is idempotent, so that is safe,
  but it is safe by design rather than by transaction.
- **Single node, single writer.** No concurrency control, no partition pruning on
  bronze, no incremental gold.
- **No late-arrival policy beyond `lsn`.** An event whose `lsn` is lower than the
  checkpoint is skipped by an incremental run. If a producer ever sends an older
  event late, it is dropped silently. The checkpoint would need a lookback window
  to handle that.
- **`order_date` is carried in the event, not derived from event time.** That is
  what lets late data keep its business date, and it is also a trust assumption
  about the producer.

## At ten times the data

- Replace Parquet-plus-rename with Delta or Iceberg, so the silver merge is a
  real `MERGE` with a transaction log and time travel.
- Compact bronze into larger files and partition it by event date, so a merge
  reads only what it needs.
- Move the checkpoint into the table format's own version, so offset and data
  commit together.
- Make gold incremental with its own `MERGE`, and keep the rebuild path as a
  nightly correctness check rather than the only path.
- Add a dead-letter table for rejected events, with an alert on a non-zero count.

## Layout

```
src/cdc_lakehouse/events.py     the event contract and schema
src/cdc_lakehouse/layers.py     bronze append, silver merge, gold build
src/cdc_lakehouse/pipeline.py   checkpoints, ingest, rebuild, verify
src/cdc_lakehouse/cli.py        ingest / rebuild / verify / demo
scripts/generate_changes.py     seeded synthetic events, shuffled batch, bad line
tests/                          23 tests
```

Events are invented. Nothing here reads a real database or a real company's data.
