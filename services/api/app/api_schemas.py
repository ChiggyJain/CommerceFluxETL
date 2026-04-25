
from datetime import date, datetime
from decimal import Decimal
from pydantic import BaseModel, Field
from typing import Literal


class CreateOrderRequest(BaseModel):
    customer_id: int = Field(gt=0)
    order_status: Literal["CREATED", "CONFIRMED", "PACKED", "SHIPPED", "DELIVERED", "CANCELLED"]
    order_amount: Decimal = Field(gt=0)

class CreatePaymentRequest(BaseModel):
    order_id: int = Field(gt=0)
    payment_status: Literal["PENDING", "SUCCESS", "FAILED", "REFUNDED", "CANCELLED"]
    payment_method: str = Field(min_length=2, max_length=50)
    paid_amount: Decimal = Field(gt=0)

class CreateResponse(BaseModel):
    id: int
    message: str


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
