
from datetime import date
from fastapi import FastAPI, Query
from services.api.app.queries import (
    fetch_daily_sales,
    fetch_payment_success_rate,
    fetch_top_customers,
)

app = FastAPI(title="CommerceFlux KPI API", version="0.4.0")


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "api"}


@app.get("/kpi/daily-sales")
async def kpi_daily_sales(from_date:str, to_date: str) -> dict:
    data = fetch_daily_sales(from_date, to_date)
    return {"count": len(data), "items": data}


@app.get("/kpi/payment-success-rate")
async def kpi_payment_success_rate(from_date:str, to_date: str) -> dict:
    data = fetch_payment_success_rate(from_date, to_date)
    return {"count": len(data), "items": data}


@app.get("/kpi/top-customers")
async def kpi_top_customers(from_date: str, to_date: str) -> dict:
    data = fetch_top_customers(from_date, to_date)
    return {"count": len(data), "items": data}
