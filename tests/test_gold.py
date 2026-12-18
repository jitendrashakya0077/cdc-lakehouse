"""Gold is business-shaped, and deletes have to be visible there."""
from conftest import q, silver


def _gold(lake, name):
    return f"read_parquet('{lake / 'gold' / (name + '.parquet')}')"


def test_deleted_orders_are_not_in_the_fact_table(lake):
    assert q(lake, f"""
        select count(*) from {_gold(lake, 'fct_orders')} f
        join {silver(lake, 'orders')} s using (order_id)
        where s._is_deleted""")[0][0] == 0


def test_orders_outlive_a_deleted_customer_and_are_flagged(lake):
    flagged = q(lake, f"select count(*) from {_gold(lake, 'fct_orders')} "
                      f"where customer_missing")[0][0]
    assert flagged > 0
    unexplained = q(lake, f"""
        select count(*) from {_gold(lake, 'fct_orders')} f
        where f.customer_missing
          and not exists (select 1 from {silver(lake, 'customers')} c
                          where c.customer_id = f.customer_id and c._is_deleted)""")[0][0]
    assert unexplained == 0


def test_revenue_reconciles_with_the_fact_table(lake):
    mart = q(lake, f"""
        select cast(sum(revenue) as decimal(18,2))
        from read_parquet('{lake / 'gold' / 'revenue_daily'}/**/*.parquet')""")[0][0]
    facts = q(lake, f"""
        select cast(sum(amount) as decimal(18,2)) from {_gold(lake, 'fct_orders')}
        where status <> 'cancelled'""")[0][0]
    assert mart == facts


def test_dimension_excludes_deleted_customers(lake):
    assert q(lake, f"select count(*) from {_gold(lake, 'dim_customer')}")[0][0] == 113
