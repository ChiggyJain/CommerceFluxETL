
import json
from datetime import timezone, datetime
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError
from sqlalchemy import text
from libs.common.config import settings
from libs.common.db import get_mysql_engine
from libs.common.logger import get_logger
from libs.common.schemas import CuratedOrderEvent, CuratedPaymentEvent
from services.loader.app.kpi_updater import refresh_all_kpis_for_date



# getting logger object
logger = get_logger("loader")


def extract_date(dt_text: str) -> str:
    # supports "YYYY-MM-DD HH:MM:SS" and ISO formats
    return dt_text.split("T")[0].split(" ")[0]

def normalize_datetime(dt):

    if dt is None:
        return None
    # Epoch milliseconds (Debezium source_ts_ms)
    if isinstance(dt, (int, float)):
        return datetime.fromtimestamp(dt / 1000, tz=timezone.utc).replace(tzinfo=None)
    # String handling
    if isinstance(dt, str):
        dt = dt.strip()
        # Handle Z (UTC)
        if dt.endswith("Z"):
            dt = dt.replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(dt) \
                .astimezone(timezone.utc) \
                .replace(tzinfo=None)
        except Exception as e:
            raise ValueError(f"Invalid datetime string: {dt}") from e
    # Already datetime
    if isinstance(dt, datetime):
        return dt.replace(tzinfo=None)

    raise TypeError(f"Unsupported datetime type: {type(dt)}")



# this function return producer instances based on given configurations
def get_producer() -> Producer:
    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        # durability
        "acks": "all",
        # retries
        "retries": 5,
        # idempotence
        "enable.idempotence": True,
        # batching (recommended)
        "linger.ms": 10,
        "batch.num.messages": 10000,
    })


# this function return consumer instances based on given configurations
def get_consumer() -> Consumer:
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        # group id
        "group.id": settings.loader_group_id,
        # manual commit
        "enable.auto.commit": False,
        # offset reset policy
        "auto.offset.reset": "earliest",
    })
    # subscribe to topics
    consumer.subscribe(settings.loader_topics)
    return consumer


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


def upsert_order_fact(event: CuratedOrderEvent) -> None:
    sql = text(
        """
        INSERT INTO fact_order_payment (
            order_id, customer_id, order_status, order_amount,
            order_created_at, order_updated_at, source_order_ts_ms, transformed_at
        ) VALUES (
            :order_id, :customer_id, :order_status, :order_amount,
            :order_created_at, :order_updated_at, :source_order_ts_ms, :transformed_at
        )
        ON DUPLICATE KEY UPDATE
            customer_id = VALUES(customer_id),
            order_status = VALUES(order_status),
            order_amount = VALUES(order_amount),
            order_created_at = VALUES(order_created_at),
            order_updated_at = VALUES(order_updated_at),
            source_order_ts_ms = VALUES(source_order_ts_ms),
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
                "order_created_at": normalize_datetime(event.created_at),
                "order_updated_at": normalize_datetime(event.updated_at),
                "source_order_ts_ms": event.source_ts_ms,
                "transformed_at": normalize_datetime(event.transformed_at),
            },
        )



def upsert_payment_fact(event: CuratedPaymentEvent) -> None:
    sql = text(
        """
        INSERT INTO fact_order_payment (
            order_id, payment_id, payment_status, payment_method, paid_amount,
            payment_created_at, payment_updated_at, source_payment_ts_ms, transformed_at
        ) VALUES (
            :order_id, :payment_id, :payment_status, :payment_method, :paid_amount,
            :payment_created_at, :payment_updated_at, :source_payment_ts_ms, :transformed_at
        )
        ON DUPLICATE KEY UPDATE
            payment_id = VALUES(payment_id),
            payment_status = VALUES(payment_status),
            payment_method = VALUES(payment_method),
            paid_amount = VALUES(paid_amount),
            payment_created_at = VALUES(payment_created_at),
            payment_updated_at = VALUES(payment_updated_at),
            source_payment_ts_ms = VALUES(source_payment_ts_ms),
            transformed_at = VALUES(transformed_at)
        """
    )

    engine = get_mysql_engine()
    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "order_id": event.order_id,
                "payment_id": event.id,
                "payment_status": event.payment_status,
                "payment_method": event.payment_method,
                "paid_amount": str(event.paid_amount),
                "payment_created_at": normalize_datetime(event.created_at),
                "payment_updated_at": normalize_datetime(event.updated_at),
                "source_payment_ts_ms": event.source_ts_ms,
                "transformed_at": normalize_datetime(event.transformed_at),
            },
        )




def run() -> None:

    # logger information will be print on console
    logger.info("Loader started. Topics=%s", settings.loader_topics)

    # getting instances of producer and consumer
    producer = get_producer()
    consumer = get_consumer()
    
    # infinte loop
    try:
        while True:
            # consuming the single message at a time only
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error("Kafka error: %s", msg.error())
                continue
            raw_value = msg.value().decode("utf-8", errors="replace")
            print(f"raw_value: {raw_value}\n")
            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()
            try:
                payload = json.loads(raw_value)
                print(f"payload: {payload}\n")
                if topic.endswith(".orders"):
                    event = CuratedOrderEvent.model_validate(payload)
                    # inserting records into mysql respective tables
                    upsert_order_fact(event)
                    target_date = extract_date(event.created_at)
                    # refreshing kpis respective mysql tables
                    refresh_all_kpis_for_date(target_date)
                elif topic.endswith(".payments"):
                    # inserting records into mysql respective tables
                    event = CuratedPaymentEvent.model_validate(payload)
                    upsert_payment_fact(event)
                    # refreshing kpis respective mysql tables
                    target_date = extract_date(event.created_at)
                    refresh_all_kpis_for_date(target_date)
                else:
                    raise ValueError(f"Unsupported topic: {topic}")
            except (json.JSONDecodeError, ValidationError, ValueError, Exception) as exc:
                # if any exception occured then logger showing error on console
                # storing topic details into dead letter topic queue for further detailed analysis
                logger.exception("Loader failed at %s[%s]@%s", topic, partition, offset)
                send_dlq(producer, str(exc), raw_value, topic, partition, offset)
            # committing the consumed single respective message at a time only
            consumer.commit(message=msg, asynchronous=False)

    # consumer.close() ensures cleanup always happens, even on crash or Ctrl+C.
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
