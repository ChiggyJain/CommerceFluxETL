
from sqlalchemy import text
from libs.common.db import get_mysql_engine


def refresh_daily_sales(target_date: str) -> None:
    sql = text(
        """
        INSERT INTO kpi_daily_sales 
        (
            sales_date, total_orders, gross_revenue, paid_orders, paid_revenue, updated_at
        )
        SELECT
        :target_date AS sales_date,
        COALESCE(COUNT(*), 0) AS total_orders,
        COALESCE(SUM(order_amount), 0) AS gross_revenue,
        COALESCE(SUM(CASE WHEN payment_status = 'SUCCESS' THEN 1 ELSE 0 END), 0) AS paid_orders,
        COALESCE(SUM(CASE WHEN payment_status = 'SUCCESS' THEN paid_amount ELSE 0 END), 0) AS paid_revenue,
        NOW() AS updated_at
        FROM fact_order_payment
        WHERE 1
        AND customer_id>0
        AND order_status IN ('CONFIRMED', 'PACKED', 'SHIPPED', 'DELIVERED')
        AND order_amount>0
        AND DATE(order_created_at) = :target_date
        HAVING total_orders>0
        ON DUPLICATE KEY UPDATE
            total_orders = VALUES(total_orders),
            gross_revenue = VALUES(gross_revenue),
            paid_orders = VALUES(paid_orders),
            paid_revenue = VALUES(paid_revenue),
            updated_at = VALUES(updated_at)
        """
    )
    engine = get_mysql_engine()
    with engine.begin() as conn:
        conn.execute(sql, {"target_date": target_date})


def refresh_payment_success_rate(target_date: str) -> None:
    sql = text(
        """
        INSERT INTO kpi_payment_success_rate 
        (
            kpi_date, total_payments, success_payments, success_rate_pct, updated_at
        )
        SELECT
        :target_date AS kpi_date,
        COALESCE(COUNT(*), 0) AS total_payments,
        COALESCE(SUM(CASE WHEN payment_status = 'SUCCESS' THEN 1 ELSE 0 END), 0) AS success_payments,
        COALESCE((CASE
            WHEN COUNT(*) = 0 THEN 0
            ELSE ROUND((SUM(CASE WHEN payment_status = 'SUCCESS' THEN 1 ELSE 0 END) * 100.0) / COUNT(*), 2)
        END), 0) AS success_rate_pct,
        NOW() AS updated_at
        FROM fact_order_payment
        WHERE 1
        AND order_id>0
        AND customer_id>0
        AND order_status IN ('CONFIRMED', 'PACKED', 'SHIPPED', 'DELIVERED')
        AND order_amount>0
        AND payment_id IS NOT NULL
        AND payment_status IS NOT NULL
        AND payment_method IS NOT NULL
        AND paid_amount>=0
        AND DATE(payment_created_at) = :target_date
        HAVING total_payments>0
        ON DUPLICATE KEY UPDATE
            total_payments = VALUES(total_payments),
            success_payments = VALUES(success_payments),
            success_rate_pct = VALUES(success_rate_pct),
            updated_at = VALUES(updated_at)
        """
    )
    engine = get_mysql_engine()
    with engine.begin() as conn:
        conn.execute(sql, {"target_date": target_date})


def refresh_top_customers(target_date: str, top_n: int = 10) -> None:

    delete_sql = text("DELETE FROM kpi_top_customers WHERE snapshot_date = :target_date")

    insert_sql = text(
        """
        INSERT INTO kpi_top_customers 
        (
            snapshot_date, customer_id, paid_orders, paid_revenue, rank_no, updated_at
        )
        SELECT
        :target_date AS snapshot_date,
        ranked.customer_id,
        ranked.paid_orders,
        ranked.paid_revenue,
        ranked.rank_no,
        NOW() AS updated_at
        FROM (
            SELECT
            customer_id,
            COALESCE(COUNT(*), 0) AS paid_orders,
            COALESCE(SUM(paid_amount), 0) AS paid_revenue,
            ROW_NUMBER() OVER (ORDER BY SUM(paid_amount) DESC, customer_id ASC) AS rank_no
            FROM fact_order_payment
            WHERE 1
            AND order_id>0
            AND customer_id>0
            AND order_status IN ('CONFIRMED', 'PACKED', 'SHIPPED', 'DELIVERED')
            AND order_amount>0
            AND payment_id IS NOT NULL
            AND payment_status = 'SUCCESS'
            AND payment_method IS NOT NULL
            AND paid_amount>0
            AND DATE(payment_created_at) = :target_date
            GROUP BY customer_id
        ) ranked
        WHERE 1
        AND ranked.rank_no>=0
        AND ranked.rank_no<=:top_n
        """
    )

    engine = get_mysql_engine()
    with engine.begin() as conn:
        conn.execute(delete_sql, {"target_date": target_date})
        conn.execute(insert_sql, {"target_date": target_date, "top_n": top_n})



def refresh_all_kpis_for_date(target_date: str) -> None:
    refresh_daily_sales(target_date)
    refresh_payment_success_rate(target_date)
    refresh_top_customers(target_date)
