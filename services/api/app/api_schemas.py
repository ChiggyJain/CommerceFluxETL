from datetime import date, datetime
from decimal import Decimal
from pydantic import BaseModel


class DailySalesItem(BaseModel):
    sales_date: date
    total_orders: int
    gross_revenue: Decimal
    paid_orders: int
    paid_revenue: Decimal
    updated_at: datetime


class PaymentSuccessRateItem(BaseModel):
    kpi_date: date
    total_payments: int
    success_payments: int
    success_rate_pct: Decimal
    updated_at: datetime


class TopCustomerItem(BaseModel):
    snapshot_date: date
    customer_id: int
    paid_orders: int
    paid_revenue: Decimal
    rank_no: int
    updated_at: datetime


class DailySalesResponse(BaseModel):
    count: int
    items: list[DailySalesItem]


class PaymentSuccessRateResponse(BaseModel):
    count: int
    items: list[PaymentSuccessRateItem]


class TopCustomersResponse(BaseModel):
    count: int
    items: list[TopCustomerItem]


class ErrorResponse(BaseModel):
    detail: str
