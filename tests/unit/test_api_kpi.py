
from fastapi.testclient import TestClient
from services.api.app.main import app


def test_health():
    client = TestClient(app)
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_kpi_daily_sales(monkeypatch):
    from_date = "2026-04-25"
    to_date = "2026-04-30"
    def fake_fetch(from_date: str, to_date: str):
        return [
            {
                "sales_date": "2026-04-25",
                "total_orders": 5,
                "gross_revenue": "3846.49",
                "paid_orders": 4,
                "paid_revenue": "3047.49",
                "updated_at": "2026-04-25T12:00:00",
            }
        ]
    # this function [fetch_daily_sales] will be replace by this function [fake_fetch] during the runtime testing only
    monkeypatch.setattr("services.api.app.main.fetch_daily_sales", fake_fetch)
    # client object is created
    client = TestClient(app)
    # hitting get request api with parameters
    resp = client.get(
        "/kpi/daily-sales", 
        params = {"from_date": from_date, "to_date": to_date}
    )
    # checking response
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 1
    assert body["items"][0]["total_orders"] == 5


def test_kpi_top_customers(monkeypatch):
    from_date = "2026-04-25"
    to_date = "2026-04-30"
    def fake_fetch(from_date: str, to_date: str):
        return [
            {
                "snapshot_date": from_date,
                "customer_id": 101,
                "paid_orders": 2,
                "paid_revenue": "748.99",
                "rank_no": 1,
                "updated_at": "2026-04-25T12:00:00",
            }
        ]
    # this function [fetch_top_customers] will be replace by this function [fake_fetch] during the runtime testing only
    monkeypatch.setattr("services.api.app.main.fetch_top_customers", fake_fetch)
    # client object is created
    client = TestClient(app)
    # hitting get request api with parameters
    resp = client.get(
        "/kpi/top-customers", 
        params = {"from_date": from_date, "to_date": to_date}
    )
    # checking response
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 1
    assert body["items"][0]["customer_id"] == 101
