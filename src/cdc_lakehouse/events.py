"""The change event contract.

One envelope shape for every table, modelled on what Debezium emits: an
operation, the row before, the row after, a log sequence number, and the time
the change happened in the source system.

The schema lives here rather than in the merge SQL so that adding a column is one
edit and every layer picks it up. The tradeoff is that schema changes are code
changes; a schema registry is the production answer, and this project says so
instead of pretending otherwise.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

# Column name -> SQL type, per source table. Order matters: it defines the
# column order of the silver tables and therefore their Parquet layout.
SCHEMAS: dict[str, dict[str, str]] = {
    "customers": {
        "customer_id": "VARCHAR",
        "email": "VARCHAR",
        "full_name": "VARCHAR",
        "city": "VARCHAR",
        "segment": "VARCHAR",
        "status": "VARCHAR",
    },
    "products": {
        "product_id": "VARCHAR",
        "name": "VARCHAR",
        "category": "VARCHAR",
        "unit_price": "DOUBLE",
    },
    "orders": {
        "order_id": "VARCHAR",
        "customer_id": "VARCHAR",
        "product_id": "VARCHAR",
        "quantity": "INTEGER",
        "amount": "DOUBLE",
        "status": "VARCHAR",
        "order_date": "DATE",
    },
}

KEYS: dict[str, str] = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
}

OPS = {"c", "r", "u", "d"}


class EventError(ValueError):
    """A malformed change event. Loud on purpose: bad events are quarantined."""


@dataclass(frozen=True)
class ChangeEvent:
    event_id: str
    op: str
    table: str
    key: str
    ts_ms: int
    lsn: int
    before: dict[str, Any] | None
    after: dict[str, Any] | None
    batch_id: str = ""
    ingested_at: str = ""

    @classmethod
    def from_dict(cls, data: dict[str, Any], batch_id: str = "") -> "ChangeEvent":
        for field in ("event_id", "op", "table", "key", "ts_ms", "lsn"):
            if field not in data:
                raise EventError(f"missing field: {field}")
        if data["op"] not in OPS:
            raise EventError(f"unknown op: {data['op']!r}")
        if data["table"] not in SCHEMAS:
            raise EventError(f"unknown table: {data['table']!r}")
        if data["op"] in {"c", "r", "u"} and not data.get("after"):
            raise EventError(f"op {data['op']!r} needs an 'after' image")
        if data["op"] == "d" and not data.get("before"):
            raise EventError("delete needs a 'before' image")
        return cls(
            event_id=str(data["event_id"]),
            op=data["op"],
            table=data["table"],
            key=str(data["key"]),
            ts_ms=int(data["ts_ms"]),
            lsn=int(data["lsn"]),
            before=data.get("before"),
            after=data.get("after"),
            batch_id=batch_id,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "op": self.op,
            "table": self.table,
            "key": self.key,
            "ts_ms": self.ts_ms,
            "lsn": self.lsn,
            "before": self.before,
            "after": self.after,
            "batch_id": self.batch_id,
            "ingested_at": self.ingested_at,
        }


def parse_jsonl(path: str, batch_id: str = "") -> tuple[list[ChangeEvent], list[dict]]:
    """Parse a landing file into events plus a quarantine list."""
    events: list[ChangeEvent] = []
    rejected: list[dict] = []
    with open(path) as fh:
        for lineno, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
                events.append(ChangeEvent.from_dict(payload, batch_id=batch_id))
            except (json.JSONDecodeError, EventError) as exc:
                rejected.append({"line": lineno, "reason": str(exc), "raw": line[:500]})
    return events, rejected
