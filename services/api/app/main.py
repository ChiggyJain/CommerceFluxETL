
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

app = FastAPI(title="CommerceFlux KPI API", version="0.4.0")


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "api"}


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
