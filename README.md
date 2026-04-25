# CommerceFlux-ETL

Production-grade E-commerce ETL platform using **MySQL binlog CDC (Debezium)**, **Kafka (KRaft)**, **Python services**, and **analytics KPI marts**.

## Why this project
This project demonstrates senior-level data engineering patterns:
- Log-based CDC (no DB triggers)
- Event-driven processing with DLQ handling
- Idempotent upsert loading into fact/KPI marts
- API serving layer for business metrics
- Testable modular services

## Architecture
1. OLTP writes happen in MySQL (`orders`, `payments`)
2. Debezium connector captures binlog changes
3. Kafka receives CDC events (`commerceflux.cdc.*`)
4. Transformer validates and standardizes events; bad events go to DLQ
5. Loader upserts into `fact_order_payment` and refreshes KPI marts
6. FastAPI exposes KPI endpoints

## Tech Stack
- Python 3.12
- FastAPI, Pydantic, SQLAlchemy
- Confluent Kafka Python client
- MySQL 8
- Kafka (KRaft), Kafka Connect (Debezium)
- Docker Compose
- Pytest

## Repository Structure
- `services/ingestor` (deprecated for CDC path, kept for optional custom ingestion)
- `services/transformer` (Kafka consume/validate/DLQ)
- `services/loader` (fact + KPI loading)
- `services/api` (KPI APIs)
- `libs/common` (shared config/db/logger/schemas)
- `infra/docker-compose` (local infra stack)
- `configs` (Debezium connector config)
- `scripts` (SQL bootstrap)
- `tests` (unit + integration)

## Data Model (analytics-first)
- `fact_order_payment`
- `kpi_daily_sales`
- `kpi_payment_success_rate`
- `kpi_top_customers`

## Flow
1. **Source OLTP**: MySQL tables (`orders`, `payments`)
2. **CDC**: Debezium MySQL connector reads binlog
3. **Streaming Bus**: Kafka topics (`commerceflux.cdc.commerceflux.orders`, `...payments`)
4. **Transformer**:
   - Consume CDC topics
   - Validate with Pydantic
   - Publish curated events
   - Send bad events to `commerceflux.dlq`
5. **Loader**:
   - Consume curated topics
   - Upsert into `fact_order_payment`
   - Refresh KPI tables:
     - `kpi_daily_sales`
     - `kpi_payment_success_rate`
     - `kpi_top_customers`
   - Send failed loads to `commerceflux.loader.dlq`
6. **Serving**: FastAPI reads KPI marts and exposes endpoints

## Reliability Controls
- Consumer group offsets (at-least-once pipeline)
- Idempotent DB upserts (`ON DUPLICATE KEY UPDATE`)
- DLQ for transform/load failures
- Re-runnable KPI refresh per date

## Design Notes
- `fact_order_payment` stores latest state at order granularity
- KPI tables are materialized for fast API reads
- CDC path is log-based (production-style) instead of trigger-based


## Local Run

1. Install dependencies
   ```bash
   pip install -r requirements.txt
   ```

2. Environment Setup
   ```bash
   cp .env.example .env
   Update .env with your local values.
   ```

3. Start infra
   ```bash
   cd infra/docker-compose
   docker compose down -v && docker compose build --no-cache && docker compose up -d --force-recreate
   ```

4. Register Debezium connector
   ```bash
   curl -X POST http://localhost:8083/connectors \
   -H "Content-Type: application/json" \
   --data @configs/mysql-commerceflux-connector.json
   ```

5. Bootstrap analytics tables
   ```bash
   cd ../..
   docker exec -i commerceflux-mysql mysql -uroot -pc < scripts/bootstrap_phase3_analytics_first.sql
   ```

6. Run transformer + loader + API
   ```bash
   uvicorn services.api.app.main:app --reload --port 8000
   python3 -m services.transformer.app.main
   python3 -m services.loader.app.main
   ```

7. Order creating Endpoints
   ```
   POST http://0.0.0.0:8000/app/orders
   Params:
   {
      "customer_id" : "PutHereAnyIntegerNumberOnly",
      "order_status" : "AnyOnePossibleValueAre['CREATED', 'CONFIRMED', 'PACKED', 'SHIPPED', 'DELIVERED', 'CANCELLED']",
      "order_amount" : "PutHereAnyAmount"
   }
   ```

8. Payment creating Endpoints [After order creation]
   ```
   POST http://0.0.0.0:8000/app/payments
   Params:
   {
      "order_id" : "Put-Here-OrderID-From-Order-Creating-EndPoints",
      "payment_status" : "AnyOnePossibleValueAre['SUCCESS', 'FAILED', 'PENDING']",
      "payment_method" : "AnyOnePossibleValueAre['UPI', 'CARD', 'NETBANKING']",
      "paid_amount" : "Put-Here-OrderAmt-Which-You-Have-Used-Against-Given-OrderID-Only"
   }
   ```

9. KPI Endpoints
   ```
   GET /kpi/daily-sales?from_date=Put-Here-Any-Date(YYYY-MM-DD)&to_date=(YYYY-MM-DD)
   GET /kpi/payment-success-rate?from_date=Put-Here-Any-Date(YYYY-MM-DD)&to_date=(YYYY-MM-DD)
   GET /kpi/top-customers?from_date=Put-Here-Any-Date(YYYY-MM-DD)&to_date=(YYYY-MM-DD)
   ```

10. Testing
      ```
      pytest -q tests/unit
      pytest -q tests/integration/test_kpi_updater.py
      ```

11. Kafka UI
      ```
      http://localhost:8080
      ```






