"""Silver is current state per key, produced from the event log."""
from conftest import bronze, q, silver


def test_creates_land_as_rows(lake):
    rows = q(lake, f"select count(*) from {silver(lake, 'customers')}")[0][0]
    assert rows == 120


def test_updates_overwrite_the_previous_value(lake):
    # The last event for each key must be the one reflected in silver.
    mismatched = q(lake, f"""
        with latest as (
            select key, arg_max(op, lsn) as last_op
            from {bronze(lake)} where tbl = 'orders' group by 1
        )
        select count(*) from latest l
        join {silver(lake, 'orders')} s on s.order_id = l.key
        where s._is_deleted <> (l.last_op = 'd')""")[0][0]
    assert mismatched == 0


def test_deletes_become_tombstones(lake):
    deleted = q(lake, f"select count(*) from {silver(lake, 'orders')} where _is_deleted")[0][0]
    assert deleted == 8
    assert q(lake, f"select count(*) from {silver(lake, 'customers')} where _is_deleted")[0][0] == 7


def test_a_deleted_key_can_come_back(lake):
    revived = q(lake, f"""
        select count(*) from {silver(lake, 'customers')} s
        where exists (
            select 1 from {bronze(lake)} b
            where b.tbl = 'customers' and b.key = s.customer_id and b.op = 'd')
          and exists (
            select 1 from {bronze(lake)} b
            where b.tbl = 'customers' and b.key = s.customer_id and b.op = 'c'
              and b.lsn > (select max(lsn) from {bronze(lake)} b2
                           where b2.tbl = 'customers' and b2.key = s.customer_id and b2.op = 'd'))
          and not s._is_deleted""")[0][0]
    assert revived == 2


def test_silver_keeps_one_row_per_key(lake):
    duplicates = q(lake, f"""
        select count(*) from (
            select customer_id from {silver(lake, 'customers')}
            group by 1 having count(*) > 1)""")[0][0]
    assert duplicates == 0
