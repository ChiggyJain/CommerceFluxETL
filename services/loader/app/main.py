
import json
from datetime import timezone, datetime
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError
from sqlalchemy import text
from libs.common.config import settings
from libs.common.db import get_mysql_engine
from libs.common.logger import get_logger
from libs.common.schemas import CuratedOrderEvent, CuratedPaymentEvent

logger = get_logger("loader")


def get_consumer() -> Consumer:
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.loader_group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(conf)
    consumer.subscribe(settings.loader_topics)
    return consumer


def get_producer() -> Producer:
    return Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})


def send_dlq(producer: Producer, error: str, msg_value: str, topic: str, partition: int, offset: int) -> None:
    payload = {
        "error": error,
        "raw_value": msg_value,
        "source_topic": topic,
        "source_partition": partition,
        "source_offset": offset,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    producer.produce(
        topic=settings.loader_dlq_topic,
        value=json.dumps(payload, default=str).encode("utf-8"),
    )
    producer.flush()


def upsert_order(event: CuratedOrderEvent) -> None:
    sql = text(
        """
        INSERT INTO orders_analytics
        (order_id, customer_id, order_status, order_amount, created_at, updated_at, source_ts_ms, transformed_at)
        VALUES
        (:order_id, :customer_id, :order_status, :order_amount, :created_at, :updated_at, :source_ts_ms, :transformed_at)
        ON DUPLICATE KEY UPDATE
          customer_id = VALUES(customer_id),
          order_status = VALUES(order_status),
          order_amount = VALUES(order_amount),
          created_at = VALUES(created_at),
          updated_at = VALUES(updated_at),
          source_ts_ms = VALUES(source_ts_ms),
          transformed_at = VALUES(transformed_at)
        """
    )
    engine = get_mysql_engine()
    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "order_id": event.id,
                "customer_id": event.customer_id,
                "order_status": event.order_status,
                "order_amount": str(event.order_amount),
                "created_at": event.created_at,
                "updated_at": event.updated_at,
                "source_ts_ms": event.source_ts_ms,
                "transformed_at": event.transformed_at,
            },
        )


def upsert_payment(event: CuratedPaymentEvent) -> None:
    sql = text(
        """
        INSERT INTO payments_analytics
        (payment_id, order_id, payment_status, payment_method, paid_amount, created_at, updated_at, source_ts_ms, transformed_at)
        VALUES
        (:payment_id, :order_id, :payment_status, :payment_method, :paid_amount, :created_at, :updated_at, :source_ts_ms, :transformed_at)
        ON DUPLICATE KEY UPDATE
          order_id = VALUES(order_id),
          payment_status = VALUES(payment_status),
          payment_method = VALUES(payment_method),
          paid_amount = VALUES(paid_amount),
          created_at = VALUES(created_at),
          updated_at = VALUES(updated_at),
          source_ts_ms = VALUES(source_ts_ms),
          transformed_at = VALUES(transformed_at)
        """
    )
    engine = get_mysql_engine()
    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "payment_id": event.id,
                "order_id": event.order_id,
                "payment_status": event.payment_status,
                "payment_method": event.payment_method,
                "paid_amount": str(event.paid_amount),
                "created_at": event.created_at,
                "updated_at": event.updated_at,
                "source_ts_ms": event.source_ts_ms,
                "transformed_at": event.transformed_at,
            },
        )


def run() -> None:
    logger.info("Loader started. Topics=%s", settings.loader_topics)
    consumer = get_consumer()
    producer = get_producer()

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Kafka error: %s", msg.error())
                continue

            raw_value = msg.value().decode("utf-8", errors="replace")
            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()

            try:
                payload = json.loads(raw_value)

                if topic.endswith(".orders"):
                    event = CuratedOrderEvent.model_validate(payload)
                    upsert_order(event)
                elif topic.endswith(".payments"):
                    event = CuratedPaymentEvent.model_validate(payload)
                    upsert_payment(event)
                else:
                    raise ValueError(f"Unsupported topic: {topic}")

                consumer.commit(message=msg, asynchronous=False)

            except (json.JSONDecodeError, ValidationError, ValueError, Exception) as exc:
                logger.exception("Loader failed at %s[%s]@%s", topic, partition, offset)
                send_dlq(producer, str(exc), raw_value, topic, partition, offset)

    finally:
        consumer.close()


if __name__ == "__main__":
    run()
