
USE commerceflux;

-- 1) Core fact table (latest state per order)
CREATE TABLE IF NOT EXISTS fact_order_payment (

  order_id BIGINT PRIMARY KEY,
  customer_id BIGINT NULL,
  order_status VARCHAR(50) NULL,
  order_amount DECIMAL(12,2) NULL,
  source_order_ts_ms BIGINT NULL,
  order_created_at DATETIME NULL,
  order_updated_at DATETIME NULL,
  payment_id BIGINT NULL,
  payment_status VARCHAR(50) NULL,
  payment_method VARCHAR(50) NULL,
  paid_amount DECIMAL(12,2) NULL,
  payment_created_at DATETIME NULL,
  payment_updated_at DATETIME NULL, 
  source_payment_ts_ms BIGINT NULL,
  transformed_at DATETIME NOT NULL,
  KEY idx_fop_customer_id (customer_id),
  KEY idx_fop_order_status (order_status),
  KEY idx_fop_payment_status (payment_status),
  KEY idx_fop_order_created_at (order_created_at)

);


-- 2) KPI: Daily sales
CREATE TABLE IF NOT EXISTS kpi_daily_sales (

  sales_date DATE PRIMARY KEY,
  total_orders BIGINT NOT NULL DEFAULT 0,
  gross_revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00,
  paid_orders BIGINT NOT NULL DEFAULT 0,
  paid_revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00,
  updated_at DATETIME NOT NULL,
  KEY idx_kds_updated_at (updated_at)

);


-- 3) KPI: Daily payment success rate
CREATE TABLE IF NOT EXISTS kpi_payment_success_rate (

  kpi_date DATE PRIMARY KEY,
  total_payments BIGINT NOT NULL DEFAULT 0,
  success_payments BIGINT NOT NULL DEFAULT 0,
  success_rate_pct DECIMAL(5,2) NOT NULL DEFAULT 0.00,
  updated_at DATETIME NOT NULL,
  KEY idx_kpsr_updated_at (updated_at)

);

-- 4) KPI: Top customers by paid revenue (daily snapshot)
CREATE TABLE IF NOT EXISTS kpi_top_customers (

  snapshot_date DATE NOT NULL,
  customer_id BIGINT NOT NULL,
  paid_orders BIGINT NOT NULL DEFAULT 0,
  paid_revenue DECIMAL(14,2) NOT NULL DEFAULT 0.00,
  rank_no INT NOT NULL DEFAULT 0,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (snapshot_date, customer_id),
  KEY idx_ktc_rank (snapshot_date, rank_no),
  KEY idx_ktc_revenue (snapshot_date, paid_revenue)
  
);

