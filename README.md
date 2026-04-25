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

## Local Run
1. Install dependencies
   ```bash
   pip install -r requirements.txt
