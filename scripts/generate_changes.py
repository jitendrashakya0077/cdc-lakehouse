"""Generate synthetic CDC change events in a Debezium-shaped envelope.

Three batches, deliberately awkward in the ways real change streams are:

  * updates, deletes, and a delete followed by a re-insert of the same key
  * late data: orders whose business date is weeks before the event
  * batch 3 is written with its lines shuffled, so file order is not log order

    python scripts/generate_changes.py --out data/landing
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

SEED = 20261218
CITIES = ["Agra", "Delhi", "Jaipur", "Lucknow", "Pune", "Mumbai", "Indore"]
SEGMENTS = ["retail", "smb", "enterprise"]
CATEGORIES = ["electronics", "grocery", "apparel", "home"]
FIRST = ["Asha", "Ravi", "Neha", "Vikram", "Priya", "Arjun", "Meera", "Karan",
         "Sneha", "Rahul", "Divya", "Amit", "Pooja", "Nitin", "Ritu"]
LAST = ["Sharma", "Verma", "Patel", "Iyer", "Nair", "Gupta", "Reddy", "Bose", "Khan"]

N_CUSTOMERS = 120
N_PRODUCTS = 40
N_ORDERS = 500

BASE_MS = int(datetime(2026, 11, 1, 0, 0).timestamp() * 1000)


class Emitter:
    def __init__(self) -> None:
        self.lsn = 0
        self.events: list[dict] = []

    def emit(self, op: str, table: str, key: str, before: dict | None,
             after: dict | None, day_offset: int = 0) -> None:
        self.lsn += 1
        self.events.append({
            "event_id": f"evt-{self.lsn:08d}",
            "op": op,
            "table": table,
            "key": key,
            "ts_ms": BASE_MS + self.lsn * 60_000 + day_offset * 86_400_000,
            "lsn": self.lsn,
            "before": before,
            "after": after,
        })


def build(rng: random.Random):
    em = Emitter()

    customers = {}
    for i in range(1, N_CUSTOMERS + 1):
        cid = f"C{i:03d}"
        first, last = FIRST[i % len(FIRST)], LAST[i % len(LAST)]
        row = {
            "customer_id": cid,
            "email": f"{first.lower()}.{last.lower()}{i}@example.com",
            "full_name": f"{first} {last}",
            "city": rng.choice(CITIES),
            "segment": rng.choice(SEGMENTS),
            "status": "active",
        }
        customers[cid] = row
        em.emit("c", "customers", cid, None, row)

    products = {}
    for i in range(1, N_PRODUCTS + 1):
        pid = f"P{i:03d}"
        row = {
            "product_id": pid,
            "name": f"Item {i:03d}",
            "category": rng.choice(CATEGORIES),
            "unit_price": round(rng.uniform(80, 3500), 2),
        }
        products[pid] = row
        em.emit("c", "products", pid, None, row)

    orders = {}
    order_seq = 0

    def new_order(order_date: date, day_offset: int = 0) -> None:
        nonlocal order_seq
        order_seq += 1
        oid = f"O{order_seq:06d}"
        cid = rng.choice(list(customers))
        pid = rng.choice(list(products))
        quantity = rng.randint(1, 5)
        row = {
            "order_id": oid,
            "customer_id": cid,
            "product_id": pid,
            "quantity": quantity,
            "amount": round(quantity * products[pid]["unit_price"], 2),
            "status": rng.choices(["placed", "shipped", "cancelled"], [80, 15, 5])[0],
            "order_date": order_date.isoformat(),
        }
        orders[oid] = row
        em.emit("c", "orders", oid, None, row, day_offset=day_offset)

    for _ in range(N_ORDERS):
        new_order(date(2026, 11, 1) + timedelta(days=rng.randint(0, 35)))

    batch_1_end = em.lsn

    # ---- batch 2: updates, deletes, new orders
    for cid in rng.sample(list(customers), 30):
        before = dict(customers[cid])
        customers[cid] = {**before, "city": rng.choice(CITIES),
                          "segment": rng.choice(SEGMENTS)}
        em.emit("u", "customers", cid, before, customers[cid])

    deleted_customers = rng.sample(list(customers), 4)
    for cid in deleted_customers:
        before = customers.pop(cid)
        em.emit("d", "customers", cid, before, None)

    for pid in rng.sample(list(products), 2):
        before = dict(products[pid])
        products[pid] = {**before, "unit_price": round(before["unit_price"] * 1.1, 2)}
        em.emit("u", "products", pid, before, products[pid])

    for _ in range(60):
        new_order(date(2026, 12, 1) + timedelta(days=rng.randint(0, 10)))

    for oid in rng.sample(list(orders), 15):
        before = dict(orders[oid])
        orders[oid] = {**before, "status": "shipped" if before["status"] == "placed" else before["status"]}
        em.emit("u", "orders", oid, before, orders[oid])

    batch_2_end = em.lsn

    # ---- batch 3: late orders, order deletes, a delete and re-insert
    for _ in range(40):
        # Late: business date in November, event time in December.
        new_order(date(2026, 11, 5) + timedelta(days=rng.randint(0, 15)), day_offset=45)

    for oid in rng.sample(list(orders), 8):
        before = orders.pop(oid)
        em.emit("d", "orders", oid, before, None)

    for cid in rng.sample(list(customers), 3):
        before = customers.pop(cid)
        em.emit("d", "customers", cid, before, None)

    # Deleted, then created again: the key must come back to life.
    for cid in rng.sample(list(customers), 2):
        before = customers.pop(cid)
        em.emit("d", "customers", cid, before, None)
        revived = {**before, "status": "active", "city": rng.choice(CITIES)}
        customers[cid] = revived
        em.emit("c", "customers", cid, None, revived)

    for oid in rng.sample(list(orders), 20):
        before = dict(orders[oid])
        orders[oid] = {**before, "status": "cancelled"}
        em.emit("u", "orders", oid, before, orders[oid])

    return {
        "batch_1": em.events[:batch_1_end],
        "batch_2": em.events[batch_1_end:batch_2_end],
        "batch_3": em.events[batch_2_end:],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/landing")
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    rng = random.Random(SEED)
    batches = build(rng)

    written = {}
    for name, events in batches.items():
        payload = list(events)
        if name == "batch_3":
            rng.shuffle(payload)  # file order is not log order
        path = out / f"{name}.jsonl"
        with path.open("w") as fh:
            for event in payload:
                fh.write(json.dumps(event) + "\n")
        written[name] = len(payload)

    # One malformed line, to prove bad events are quarantined rather than crashing
    # the batch.
    with (out / "batch_3.jsonl").open("a") as fh:
        fh.write('{"event_id": "evt-bad", "op": "x", "table": "orders"}\n')

    for name, count in written.items():
        print(f"{name}: {count} events")
    print(f"total {sum(written.values())} events")


if __name__ == "__main__":
    main()
