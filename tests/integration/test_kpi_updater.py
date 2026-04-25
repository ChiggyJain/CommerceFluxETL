
from sqlalchemy import text
from libs.common.db import get_mysql_engine
from services.loader.app.kpi_updater import refresh_all_kpis_for_date


def test_refresh_all_kpis_for_date():

    target_date = "2026-04-25"
    target_datetime = "2026-04-25 10:00:00"

    # fetching mysql engine
    engine = get_mysql_engine()

    with engine.begin() as conn:

        # deleting the records from respective tables based on given target-date
        conn.execute(text("DELETE FROM fact_order_payment WHERE DATE(order_created_at) = :d OR DATE(payment_created_at) = :d"), {"d": target_date})
        conn.execute(text("DELETE FROM kpi_daily_sales WHERE sales_date = :d"), {"d": target_date})
        conn.execute(text("DELETE FROM kpi_payment_success_rate WHERE kpi_date = :d"), {"d": target_date})
        conn.execute(text("DELETE FROM kpi_top_customers WHERE snapshot_date = :d"), {"d": target_date})
        
        # dumping the dummy records into respective tables
        conn.execute(
            text(
                """
                INSERT INTO fact_order_payment 
                (
                    order_id, customer_id, order_status, order_amount,
                    payment_id, payment_status, payment_method, paid_amount,
                    order_created_at, order_updated_at, payment_created_at, payment_updated_at,
                    source_order_ts_ms, source_payment_ts_ms, transformed_at
                ) 
                VALUES
                (1, 101, 'DELIVERED', 500.00, 11, 'SUCCESS', 'UPI', 500.00, :target_datetime, :target_datetime, :target_datetime, :target_datetime, 1, 1, NOW()),
                (2, 102, 'SHIPPED', 700.00, 12, 'FAILED', 'CARD', 700.00, :target_datetime, :target_datetime, :target_datetime, :target_datetime, 1, 1, NOW()),
                (3, 101, 'DELIVERED', 300.00, 13, 'SUCCESS', 'CARD', 300.00, :target_datetime, :target_datetime, :target_datetime, :target_datetime, 1, 1, NOW())
                """
            ),
            {"target_datetime": target_datetime}
        )

    # regenerating the kpis details into respective tables based on given target-date
    refresh_all_kpis_for_date(target_date)

    with engine.connect() as conn:

        # fetching daily sales records based on given target-date
        daily = conn.execute(
            text("SELECT total_orders, gross_revenue, paid_orders, paid_revenue FROM kpi_daily_sales WHERE sales_date = :d"),
            {"d": target_date},
        ).mappings().one()

        # fetching payment success rate record based on given target-date
        success = conn.execute(
            text("SELECT total_payments, success_payments, success_rate_pct FROM kpi_payment_success_rate WHERE kpi_date = :d"),
            {"d": target_date},
        ).mappings().one()

        # fetching top n customer record based on given target-date
        top = conn.execute(
            text("SELECT customer_id, paid_orders, paid_revenue, rank_no FROM kpi_top_customers WHERE snapshot_date = :d ORDER BY rank_no ASC"),
            {"d": target_date},
        ).mappings().all()

    # checking assertion sales records
    assert daily["total_orders"] == 3
    assert float(daily["gross_revenue"]) == 1500.00
    assert daily["paid_orders"] == 2
    assert float(daily["paid_revenue"]) == 800.00

    # checking assertion payment success records
    assert success["total_payments"] == 3
    assert success["success_payments"] == 2
    assert float(success["success_rate_pct"]) == 66.67

    # checking assertion top n customer records
    assert len(top) >= 1
    assert top[0]["customer_id"] == 101
    assert top[0]["rank_no"] == 1
