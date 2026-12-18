"""Run control: checkpoints, ingest, rebuild, verify.

Two properties this file is responsible for:

* an incremental ingest only reads events past the checkpoint, and
* a full rebuild ignores the checkpoint and replays everything, producing the
  same state. Those two paths are compared in the tests, which is the only way
  to trust a merge that you never rebuild.
"""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import duckdb

from .events import KEYS, SCHEMAS, parse_jsonl
from .layers import append_bronze, bronze_relation, build_gold, merge_all, silver_path


def checkpoint_path(root: Path) -> Path:
    return root / "_state" / "checkpoint.json"


def load_checkpoint(root: Path) -> dict:
    path = checkpoint_path(root)
    if not path.exists():
        return {"max_lsn": 0, "batches": []}
    return json.loads(path.read_text())


def save_checkpoint(root: Path, checkpoint: dict) -> None:
    path = checkpoint_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(checkpoint, indent=2) + "\n")


def max_bronze_lsn(root: Path) -> int:
    glob = root / "bronze" / "batch_id=*" / "events.parquet"
    if not list(root.glob("bronze/batch_id=*/events.parquet")):
        return 0
    con = duckdb.connect()
    try:
        return con.execute(f"select coalesce(max(lsn), 0) from read_parquet('{glob}')").fetchone()[0]
    finally:
        con.close()


def ingest(root: Path, batch_file: str | Path, batch_id: str | None = None,
           use_checkpoint: bool = True) -> dict:
    """Land one file in bronze, merge it into silver, rebuild gold."""
    batch_file = Path(batch_file)
    batch_id = batch_id or batch_file.stem
    events, rejected = parse_jsonl(str(batch_file), batch_id=batch_id)
    if not events:
        raise SystemExit(f"no valid events in {batch_file}; {len(rejected)} rejected")

    now = datetime.now().isoformat(timespec="seconds")
    payload = [{**event.to_dict(), "ingested_at": now} for event in events]

    append_bronze(root, payload, batch_id)

    checkpoint = load_checkpoint(root)
    since = checkpoint["max_lsn"] if use_checkpoint else None
    silver = merge_all(root, since_lsn=since)
    gold = build_gold(root)

    checkpoint["max_lsn"] = max(checkpoint.get("max_lsn", 0), max(e.lsn for e in events))
    checkpoint["batches"] = sorted({*checkpoint.get("batches", []), batch_id})
    checkpoint["updated_at"] = now
    save_checkpoint(root, checkpoint)

    return {
        "batch_id": batch_id,
        "events": len(events),
        "rejected": len(rejected),
        "rejected_detail": rejected[:5],
        "silver": silver,
        "gold": gold,
        "max_lsn": checkpoint["max_lsn"],
    }


def rebuild(root: Path) -> dict:
    """Replay every bronze event into a fresh silver and gold layer."""
    for table in SCHEMAS:
        path = silver_path(root, table)
        if path.exists():
            path.unlink()
    silver = merge_all(root, since_lsn=None)
    gold = build_gold(root)
    checkpoint = {"max_lsn": max_bronze_lsn(root),
                  "batches": sorted(p.parent.name.split("=")[1]
                                    for p in root.glob("bronze/batch_id=*/events.parquet")),
                  "updated_at": datetime.now().isoformat(timespec="seconds")}
    save_checkpoint(root, checkpoint)
    return {"silver": silver, "gold": gold, "max_lsn": checkpoint["max_lsn"]}



def checksums(root: Path) -> dict[str, tuple]:
    """Row count and content hash per silver and gold relation."""
    con = duckdb.connect()
    out: dict[str, tuple] = {}
    try:
        for table, columns in SCHEMAS.items():
            path = silver_path(root, table)
            if path.exists():
                cols = list(columns) + ["_is_deleted", "_ts_ms", "_lsn"]
                expr = ", ".join(f'"{c}"' for c in cols)
                out[f"silver.{table}"] = con.execute(
                    f"select count(*), sum(hash({expr})) from read_parquet('{path}')").fetchone()
        gold = root / "gold"
        for name in ("dim_customer", "fct_orders"):
            path = gold / f"{name}.parquet"
            if path.exists():
                cols = [r[0] for r in con.execute(
                    f"describe select * from read_parquet('{path}')").fetchall()]
                expr = ", ".join(f'"{c}"' for c in cols)
                out[f"gold.{name}"] = con.execute(
                    f"select count(*), sum(hash({expr})) from read_parquet('{path}')").fetchone()
        rev = gold / "revenue_daily"
        if rev.exists():
            out["gold.revenue_daily"] = con.execute(f"""
                select count(*), sum(hash(order_date, orders, live_orders, revenue))
                from read_parquet('{rev}/**/*.parquet')""").fetchone()
    finally:
        con.close()
    return out


def verify(root: Path) -> list[tuple[str, bool, str]]:
    """Invariants that must hold whatever the events were.

    Missing files are reported as failures rather than raising: a broken lake is
    exactly what this command is for, and a traceback is a worse answer than a
    named failing check.
    """
    con = duckdb.connect()
    results: list[tuple[str, bool, str]] = []
    try:
        for table, columns in SCHEMAS.items():
            key = KEYS[table]
            path = silver_path(root, table)
            if not path.exists():
                results.append((f"silver.{table}.exists", False, "silver file missing"))
                continue

            duplicates = con.execute(f"""
                select count(*) from (
                    select "{key}" from read_parquet('{path}')
                    group by 1 having count(*) > 1)""").fetchone()[0]
            results.append((f"silver.{table}.unique_key", duplicates == 0,
                            f"{duplicates} duplicated keys"))

            bronze_keys = con.execute(f"""
                select count(distinct key) from ({bronze_relation(root)})
                where tbl = '{table}'""").fetchone()[0]
            silver_rows = con.execute(
                f"select count(*) from read_parquet('{path}')").fetchone()[0]
            results.append((f"silver.{table}.covers_bronze", bronze_keys == silver_rows,
                            f"bronze keys {bronze_keys}, silver rows {silver_rows}"))

        gold = root / "gold"
        fct = gold / "fct_orders.parquet"
        dim = gold / "dim_customer.parquet"
        rev = gold / "revenue_daily"
        for label, path in (("dim_customer", dim), ("fct_orders", fct),
                            ("revenue_daily", rev)):
            results.append((f"gold.{label}.exists", path.exists(),
                            "present" if path.exists() else f"{path.name} missing"))

        if fct.exists() and dim.exists():
            # An order can legitimately outlive its customer: deleting a customer
            # does not delete their orders. What must never happen is an order
            # whose customer is missing for no recorded reason.
            unexplained = con.execute(f"""
                select count(*) from read_parquet('{fct}') f
                where f.customer_missing
                  and not exists (
                      select 1 from read_parquet('{silver_path(root, 'customers')}') s
                      where s.customer_id = f.customer_id and s._is_deleted)""").fetchone()[0]
            tombstoned = con.execute(
                f"select count(*) from read_parquet('{fct}') where customer_missing"
            ).fetchone()[0]
            results.append(("gold.missing_customers_are_tombstoned", unexplained == 0,
                            f"{tombstoned} orders belong to deleted customers, "
                            f"{unexplained} unexplained"))

            deleted_in_gold = con.execute(f"""
                select count(*) from read_parquet('{fct}') f
                join read_parquet('{silver_path(root, 'orders')}') s using (order_id)
                where s._is_deleted""").fetchone()[0]
            results.append(("gold.no_deleted_orders", deleted_in_gold == 0,
                            f"{deleted_in_gold} deleted orders still in gold"))

        if rev.exists() and fct.exists():
            revenue_rows = con.execute(f"""
                select cast(coalesce(sum(revenue), 0) as decimal(18,2)) from
                read_parquet('{rev}/**/*.parquet')""").fetchone()[0]
            fact_revenue = con.execute(f"""
                select cast(coalesce(sum(amount), 0) as decimal(18,2))
                from read_parquet('{fct}') where status <> 'cancelled'""").fetchone()[0]
            results.append(("gold.revenue_reconciles", revenue_rows == fact_revenue,
                            f"daily mart {revenue_rows}, facts {fact_revenue}"))

        checkpoint = load_checkpoint(root)
        bronze_max = max_bronze_lsn(root)
        results.append(("state.checkpoint_matches_bronze",
                        checkpoint.get("max_lsn", 0) == bronze_max,
                        f"checkpoint {checkpoint.get('max_lsn', 0)}, bronze {bronze_max}"))
    finally:
        con.close()
    return results
