
from datetime import date
from fastapi import FastAPI, Query, HTTPException
from services.api.app.api_schemas import (
    DailySalesResponse,
    ErrorResponse,
    PaymentSuccessRateResponse,
    TopCustomersResponse,
)
from services.api.app.queries import (
    QueryExecutionError,
    fetch_daily_sales,
    fetch_payment_success_rate,
    fetch_top_customers,
)
from services.api.app.api_schemas import (
    CreateOrderRequest, CreatePaymentRequest, CreateResponse
)
from libs.common.db import get_mysql_engine
from sqlalchemy import text


app = FastAPI(title="CommerceFlux KPI API", version="0.4.0")


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "api"}


@app.post("/app/orders", response_model=CreateResponse)
async def create_order(payload: CreateOrderRequest) -> CreateResponse:
    engine = get_mysql_engine()
    with engine.begin() as conn:
        result = conn.execute(
            text(
                """
                INSERT INTO orders 
                (   customer_id, order_status, order_amount
                )
                VALUES 
                (
                    :customer_id, :order_status, :order_amount
                )
                """
            ),
            {
                "customer_id": payload.customer_id,
                "order_status": payload.order_status,
                "order_amount": str(payload.order_amount),
            },
        )
        order_id = int(result.lastrowid)
    return CreateResponse(id=order_id, message="Order created")


@app.post("/app/payments", response_model=CreateResponse)
async def create_payment(payload: CreatePaymentRequest) -> CreateResponse:
    engine = get_mysql_engine()
    with engine.begin() as conn:
        order_exists = conn.execute(
            text("SELECT id FROM orders WHERE id = :order_id"),
            {"order_id": payload.order_id},
        ).scalar()
        if not order_exists:
            raise HTTPException(status_code=404, detail="Order not found")
        payment_exists = conn.execute(
            text("SELECT id FROM payments WHERE order_id = :order_id"),
            {"order_id": payload.order_id},
        ).scalar()
        if payment_exists:
            raise HTTPException(status_code=409, detail="Payment already exists for this order")
        result = conn.execute(
            text(
                """
                INSERT INTO payments 
                (
                    order_id, payment_status, payment_method, paid_amount
                )
                VALUES 
                (
                    :order_id, :payment_status, :payment_method, :paid_amount
                )
                """
            ),
            {
                "order_id": payload.order_id,
                "payment_status": payload.payment_status,
                "payment_method": payload.payment_method,
                "paid_amount": str(payload.paid_amount),
            },
        )
        payment_id = int(result.lastrowid)
    return CreateResponse(id=payment_id, message="Payment created")


@app.get(
    "/kpi/daily-sales",
    response_model=DailySalesResponse,
    responses={500: {"model": ErrorResponse}},
)
async def kpi_daily_sales(from_date:str, to_date: str) -> DailySalesResponse:
    try:
        data = fetch_daily_sales(from_date, to_date)
        return DailySalesResponse(count=len(data), items=data)
    except QueryExecutionError:
        raise HTTPException(status_code=500, detail="Failed to fetch daily sales KPI")


@app.get(
    "/kpi/payment-success-rate",
    response_model=PaymentSuccessRateResponse,
    responses={500: {"model": ErrorResponse}},
)
async def kpi_payment_success_rate(from_date:str, to_date: str) -> PaymentSuccessRateResponse:
    try:
        data = fetch_payment_success_rate(from_date, to_date)
        return PaymentSuccessRateResponse(count=len(data), items=data)
    except QueryExecutionError:
        raise HTTPException(status_code=500, detail="Failed to fetch payment success KPI")


@app.get(
    "/kpi/top-customers",
    response_model=TopCustomersResponse,
    responses={500: {"model": ErrorResponse}},
)
async def kpi_top_customers(from_date: str, to_date: str) -> TopCustomersResponse:
    try:
        data = fetch_top_customers(from_date, to_date)
        return TopCustomersResponse(count=len(data), items=data)
    except QueryExecutionError:
        raise HTTPException(status_code=500, detail="Failed to fetch top customers KPI")
