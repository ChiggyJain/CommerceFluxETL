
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

