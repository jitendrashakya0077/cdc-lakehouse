import json

import pytest

from cdc_lakehouse.events import ChangeEvent, EventError, parse_jsonl


def _valid(**overrides):
    base = {
        "event_id": "evt-1", "op": "c", "table": "customers", "key": "C001",
        "ts_ms": 1000, "lsn": 1,
        "before": None, "after": {"customer_id": "C001", "email": "a@b.c",
                                  "full_name": "A B", "city": "Agra",
                                  "segment": "retail", "status": "active"},
    }
    return {**base, **overrides}


def test_parses_a_valid_create():
    event = ChangeEvent.from_dict(_valid())
    assert event.key == "C001"
    assert event.after["city"] == "Agra"


def test_rejects_unknown_operation():
    with pytest.raises(EventError, match="unknown op"):
        ChangeEvent.from_dict(_valid(op="x"))


def test_rejects_unknown_table():
    with pytest.raises(EventError, match="unknown table"):
        ChangeEvent.from_dict(_valid(table="invoices"))


def test_create_needs_an_after_image():
    with pytest.raises(EventError, match="after"):
        ChangeEvent.from_dict(_valid(after=None))


def test_delete_needs_a_before_image():
    with pytest.raises(EventError, match="before"):
        ChangeEvent.from_dict(_valid(op="d", after=None, before=None))


def test_missing_field_is_reported():
    payload = _valid()
    del payload["lsn"]
    with pytest.raises(EventError, match="missing field: lsn"):
        ChangeEvent.from_dict(payload)


def test_bad_lines_are_quarantined_not_fatal(tmp_path):
    path = tmp_path / "batch.jsonl"
    path.write_text(
        json.dumps(_valid()) + "\n"
        + '{"event_id": "evt-2", "op": "z"}\n'
        + "not json at all\n")
    events, rejected = parse_jsonl(str(path))
    assert len(events) == 1
    assert len(rejected) == 2
    assert {r["line"] for r in rejected} == {2, 3}
