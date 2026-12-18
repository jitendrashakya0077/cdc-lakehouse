"""Bronze, silver and gold.

Bronze is append-only and dumb: every event is kept exactly as it arrived, with
the batch and the ingestion time attached. Nothing is deduplicated there,
because the raw record is the evidence.

Silver is current state per key, produced by a merge over the events ordered by
log sequence number. Deletes are kept as tombstones (`_is_deleted` true) rather
than removed, so a delete followed by a re-insert works, and so "why is this
order missing" has an answer.

Gold is business-shaped: current dimensions, facts, and a daily revenue mart.
"""
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import duckdb

from .events import KEYS, SCHEMAS

BRONZE_COLUMNS = {
    "event_id": "VARCHAR",
    "op": "VARCHAR",
    "tbl": "VARCHAR",
    "key": "VARCHAR",
    "ts_ms": "BIGINT",
    "lsn": "BIGINT",
    "before_json": "VARCHAR",
    "after_json": "VARCHAR",
    "batch_id": "VARCHAR",
    "ingested_at": "TIMESTAMP",
}


def _ensure_dirs(root: Path) -> None:
    for sub in ("bronze", "silver", "gold", "_state"):
        (root / sub).mkdir(parents=True, exist_ok=True)


# --------------------------------------------------------------------------- bronze

def append_bronze(root: Path, events: list[dict], batch_id: str) -> Path:
    """Append a batch of raw events to the bronze layer as one Parquet file."""
    _ensure_dirs(root)
    con = duckdb.connect()
    con.execute("create table incoming (" + ", ".join(
        f"{name} {dtype}" for name, dtype in BRONZE_COLUMNS.items()) + ")")
    rows = [
        (
            e["event_id"], e["op"], e["table"], e["key"], int(e["ts_ms"]), int(e["lsn"]),
            json.dumps(e.get("before")) if e.get("before") is not None else None,
            json.dumps(e.get("after")) if e.get("after") is not None else None,
            batch_id, e.get("ingested_at"),
        )
        for e in events
    ]
    if rows:
        con.executemany("insert into incoming values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    target = root / "bronze" / f"batch_id={batch_id}" / "events.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    con.execute("copy incoming to ? (format parquet, overwrite true)", [str(target)])
    con.close()
    return target


def bronze_relation(root: Path, since_lsn: int | None = None) -> str:
    """SQL selecting bronze events, optionally only those past a checkpoint."""
    glob = str(root / "bronze" / "batch_id=*" / "events.parquet")
    base = f"read_parquet('{glob}')"
    if since_lsn is None:
        return f"select * from {base}"
    return f"select * from {base} where lsn > {since_lsn}"


# --------------------------------------------------------------------------- silver

def silver_path(root: Path, table: str) -> Path:
    return root / "silver" / f"{table}.parquet"


def merge_table(root: Path, table: str, con: duckdb.DuckDBPyConnection,
                since_lsn: int | None = None) -> dict[str, int]:
    """Merge bronze events for one table into its silver current-state file."""
    columns = SCHEMAS[table]
    key = KEYS[table]

    # Latest event per key wins. Ordering by lsn is what makes a replay and an
    # out-of-order batch produce the same state.
    con.execute(f"""
        create or replace temp table latest as
        select * from (
            select *, row_number() over (partition by key order by lsn desc, ts_ms desc, event_id desc) as rn
            from ({bronze_relation(root, since_lsn)})
            where tbl = '{table}'
        ) where rn = 1""")

    def projection(json_col: str) -> str:
        parts = []
        for name, dtype in columns.items():
            cast = f"cast(json_extract_string({json_col}, '$.{name}') as {dtype})"
            parts.append(f"{cast} as {name}")
        return ",\n            ".join(parts)

    con.execute(f"""
        create or replace temp table incoming_state as
        select
            {projection('after_json')},
            false as _is_deleted,
            ts_ms as _ts_ms,
            lsn as _lsn,
            event_id as _event_id
        from latest where op <> 'd'
        union all
        select
            {projection('before_json')},
            true as _is_deleted,
            ts_ms as _ts_ms,
            lsn as _lsn,
            event_id as _event_id
        from latest where op = 'd'""")

    existing = silver_path(root, table)
    if existing.exists() and since_lsn is not None:
        con.execute(f"""
            create or replace temp table untouched as
            select * from read_parquet('{existing}')
            where "{key}" not in (select "{key}" from incoming_state)""")
    else:
        con.execute(f"""
            create or replace temp table untouched as
            select * from (select {projection('after_json')}, false as _is_deleted,
                           ts_ms as _ts_ms, lsn as _lsn, event_id as _event_id
                           from latest) where false""")

    con.execute("""
        create or replace temp table merged as
        select * from untouched
        union all
        select * from incoming_state""")

    # Write to a temp file and rename, so a crash never leaves a half-written
    # silver table behind. This is not atomic across a distributed filesystem;
    # see the README for what that costs.
    tmp = existing.with_suffix(".parquet.tmp")
    con.execute("copy merged to ? (format parquet, overwrite true)", [str(tmp)])
    os.replace(tmp, existing)

    counts = con.execute("""
        select count(*) as rows,
               count(*) filter (where _is_deleted) as deleted
        from merged""").fetchone()
    return {"rows": counts[0], "deleted": counts[1]}


def merge_all(root: Path, since_lsn: int | None = None) -> dict[str, dict[str, int]]:
    con = duckdb.connect()
    try:
        return {table: merge_table(root, table, con, since_lsn) for table in SCHEMAS}
    finally:
        con.close()


# --------------------------------------------------------------------------- gold

def build_gold(root: Path) -> dict[str, int]:
    """Rebuild the gold layer from silver. Cheap enough to rebuild every run."""
    _ensure_dirs(root)
    con = duckdb.connect()
    gold = root / "gold"
    counts: dict[str, int] = {}
    try:
        for table in SCHEMAS:
            con.execute(f"create or replace view silver_{table} as "
                        f"select * from read_parquet('{silver_path(root, table)}')")

        con.execute("""
            create or replace table dim_customer as
            select customer_id, email, full_name, city, segment, status, _ts_ms, _lsn
            from silver_customers where not _is_deleted""")
        counts["dim_customer"] = con.execute("select count(*) from dim_customer").fetchone()[0]

        con.execute("""
            create or replace table fct_orders as
            select
                o.order_id,
                o.customer_id,
                o.product_id,
                o.quantity,
                o.amount,
                o.status,
                o.order_date,
                c.city as customer_city,
                c.segment as customer_segment,
                c.customer_id is null as customer_missing
            from silver_orders o
            left join dim_customer c on c.customer_id = o.customer_id
            where not o._is_deleted""")
        counts["fct_orders"] = con.execute("select count(*) from fct_orders").fetchone()[0]

        con.execute("""
            create or replace table revenue_daily as
            select
                order_date,
                count(*) as orders,
                count(*) filter (where status <> 'cancelled') as live_orders,
                round(sum(amount) filter (where status <> 'cancelled'), 2) as revenue
            from fct_orders
            group by 1""")
        counts["revenue_daily"] = con.execute("select count(*) from revenue_daily").fetchone()[0]

        # Small tables as single files, the partitioned mart as date= folders.
        for name in ("dim_customer", "fct_orders"):
            target = gold / f"{name}.parquet"
            tmp = target.with_suffix(".parquet.tmp")
            con.execute(f"copy {name} to ? (format parquet, overwrite true)", [str(tmp)])
            os.replace(tmp, target)

        partition_root = gold / "revenue_daily"
        if partition_root.exists():
            shutil.rmtree(partition_root)
        con.execute(f"""
            copy (select * from revenue_daily)
            to '{partition_root}' (format parquet, partition_by (order_date), overwrite true)""")
    finally:
        con.close()
    return counts
