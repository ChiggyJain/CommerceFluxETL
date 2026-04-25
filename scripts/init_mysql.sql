
CREATE DATABASE IF NOT EXISTS commerceflux;
USE commerceflux;

CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;


CREATE TABLE IF NOT EXISTS orders (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  customer_id BIGINT NOT NULL,
  order_status VARCHAR(50) NOT NULL,
  order_amount DECIMAL(12,2) NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS payments (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  order_id BIGINT NOT NULL,
  payment_status VARCHAR(50) NOT NULL,
  payment_method VARCHAR(50) NOT NULL,
  paid_amount DECIMAL(12,2) NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_payments_order_id (order_id)
);


-- 1) Core fact table (latest state per order)
CREATE TABLE IF NOT EXISTS fact_order_payment (

  order_id BIGINT PRIMARY KEY,
  customer_id BIGINT NULL,
  order_status VARCHAR(50) NOT NULL,
  order_amount DECIMAL(12,2) NOT NULL,
  source_order_ts_ms BIGINT NULL,
  order_created_at DATETIME NOT NULL,
  order_updated_at DATETIME NOT NULL,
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
  total_orders BIGINT NOT NULL,
  gross_revenue DECIMAL(14,2) NOT NULL,
  paid_orders BIGINT NOT NULL,
  paid_revenue DECIMAL(14,2) NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_kds_updated_at (updated_at)

);


-- 3) KPI: Daily payment success rate
CREATE TABLE IF NOT EXISTS kpi_payment_success_rate (

  kpi_date DATE PRIMARY KEY,
  total_payments BIGINT NOT NULL,
  success_payments BIGINT NOT NULL,
  success_rate_pct DECIMAL(5,2) NOT NULL,
  updated_at DATETIME NOT NULL,
  KEY idx_kpsr_updated_at (updated_at)

);

-- 4) KPI: Top customers by paid revenue (daily snapshot)
CREATE TABLE IF NOT EXISTS kpi_top_customers (

  snapshot_date DATE NOT NULL,
  customer_id BIGINT NOT NULL,
  paid_orders BIGINT NOT NULL,
  paid_revenue DECIMAL(14,2) NOT NULL,
  rank_no INT NOT NULL,
  updated_at DATETIME NOT NULL,
  PRIMARY KEY (snapshot_date, customer_id),
  KEY idx_ktc_rank (snapshot_date, rank_no),
  KEY idx_ktc_revenue (snapshot_date, paid_revenue)
  
);

ALTER TABLE fact_order_payment
  MODIFY customer_id BIGINT NULL,
  MODIFY order_status VARCHAR(50) NULL,
  MODIFY order_amount DECIMAL(12,2) NULL,
  MODIFY order_created_at DATETIME NULL,
  MODIFY order_updated_at DATETIME NULL;