
CREATE DATABASE IF NOT EXISTS commerceflux;
USE commerceflux;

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
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;


CREATE TABLE IF NOT EXISTS orders_analytics (
  order_id BIGINT PRIMARY KEY,
  customer_id BIGINT NOT NULL,
  order_status VARCHAR(50) NOT NULL,
  order_amount DECIMAL(12,2) NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  source_ts_ms BIGINT NOT NULL,
  transformed_at DATETIME NOT NULL
);

CREATE TABLE IF NOT EXISTS payments_analytics (
  payment_id BIGINT PRIMARY KEY,
  order_id BIGINT NOT NULL,
  payment_status VARCHAR(50) NOT NULL,
  payment_method VARCHAR(50) NOT NULL,
  paid_amount DECIMAL(12,2) NOT NULL,
  created_at DATETIME NOT NULL,
  updated_at DATETIME NOT NULL,
  source_ts_ms BIGINT NOT NULL,
  transformed_at DATETIME NOT NULL
);

-- CREATE INDEX idx_orders_customer_id ON orders_analytics(customer_id);

ALTER TABLE orders_analytics
ADD INDEX IF NOT EXISTS idx_orders_customer_id (customer_id);

-- CREATE INDEX idx_payments_order_id ON payments_analytics(order_id);

ALTER TABLE payments_analytics
ADD INDEX IF NOT EXISTS idx_payments_order_id (order_id);
