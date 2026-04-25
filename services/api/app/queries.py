
from sqlalchemy import text
from libs.common.db import get_mysql_engine
from sqlalchemy.exc import SQLAlchemyError


class QueryExecutionError(Exception):
    pass


def _run_query(sql: str, params: dict) -> list[dict]:
    try:
        engine = get_mysql_engine()
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
        return [dict(r) for r in rows]
    except SQLAlchemyError as exc:
        raise QueryExecutionError(str(exc)) from exc
    

def fetch_daily_sales(from_date: str, to_date: str) -> list[dict]:
    sql = """
        SELECT
        sales_date,
        total_orders,
        gross_revenue,
        paid_orders,
        paid_revenue,
        updated_at
        FROM kpi_daily_sales
        WHERE 1
        AND sales_date BETWEEN :from_date AND :to_date
        ORDER BY sales_date DESC
        """
    return _run_query(sql, {"from_date":from_date, "to_date":to_date})


def fetch_payment_success_rate(from_date: str, to_date: str) -> list[dict]:
    sql = text(
        """
        SELECT
        kpi_date,
        total_payments,
        success_payments,
        success_rate_pct,
        updated_at
        FROM kpi_payment_success_rate
        WHERE 1
        AND kpi_date BETWEEN :from_date AND :to_date
        ORDER BY kpi_date DESC
        """
    )
    engine = get_mysql_engine()
    with engine.connect() as conn:
        rows = conn.execute(sql, {"from_date":from_date, "to_date":to_date}).mappings().all()
    return [dict(r) for r in rows]


def fetch_top_customers(from_date: str, to_date: str) -> list[dict]:
    sql = text(
        """
        SELECT
        snapshot_date,
        customer_id,
        paid_orders,
        paid_revenue,
        rank_no,
        updated_at
        FROM kpi_top_customers
        WHERE 1
        AND snapshot_date BETWEEN :from_date AND :to_date
        ORDER BY rank_no ASC
        """
    )
    engine = get_mysql_engine()
    with engine.connect() as conn:
        rows = conn.execute(sql, {"from_date": from_date, "to_date": to_date}).mappings().all()
    return [dict(r) for r in rows]
