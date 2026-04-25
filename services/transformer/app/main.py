
import json
from datetime import datetime, timezone
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError
from libs.common.config import settings
from libs.common.logger import get_logger
from libs.common.schemas import OrderEvent, PaymentEvent
import time

# getting logger object
logger = get_logger("transformer")


# this function return producer instances based on given configurations
def make_producer() -> Producer:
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
def make_consumer() -> Consumer:
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        # group id
        "group.id": settings.transformer_group_id,
        # manual commit
        "enable.auto.commit": False,
        # offset reset policy
        "auto.offset.reset": "earliest",
    })
    # subscribe to topics
    consumer.subscribe(settings.transformer_topics)
    return consumer


# this function convert bytes into json format
def parse_json(raw_bytes: bytes) -> dict:
    return json.loads(raw_bytes.decode("utf-8"))


def target_topic(source_topic: str) -> str:
    if source_topic.endswith(".orders"):
        return f"{settings.transformer_curated_prefix}.orders"
    if source_topic.endswith(".payments"):
        return f"{settings.transformer_curated_prefix}.payments"
    return f"{settings.transformer_curated_prefix}.unknown"


# this function validates payload based on topics with own defined pydantic model settings
def validate_payload(source_topic: str, payload: dict) -> dict:
    if source_topic.endswith(".orders"):
        # validating given order payload with pydantic model inbuilt function
        # if matches then return model instances
        model = OrderEvent.model_validate(payload)
        return model.model_dump(by_alias=False)
    if source_topic.endswith(".payments"):
        # validating given payments payload with pydantic model inbuilt function
        # if matches then return model instances
        model = PaymentEvent.model_validate(payload)
        return model.model_dump(by_alias=False)
    raise ValueError(f"Unsupported topic: {source_topic}")


def send_dlq(
    producer: Producer,
    source_topic: str,
    partition: int,
    offset: int,
    raw_value: str,
    err: str,
) -> None:
    dlq_payload = {
        "source_topic": source_topic,
        "source_partition": partition,
        "source_offset": offset,
        "error": err,
        "raw_value": raw_value,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    producer.produce(
        topic=settings.transformer_dlq_topic,
        value=json.dumps(dlq_payload, default=str).encode("utf-8"),
    )


def run() -> None:

    # logger information will be print on console
    logger.info("Transformer started. Topics=%s", settings.transformer_topics)

    producer = make_producer()
    consumer = make_consumer()
    
    # infinte loop
    while True:

        batch = []
        start_time = time.time()

        # collecting 200 messages in batches
        while len(batch) < 200 and (time.time() - start_time) < 1.5:
            msg = consumer.poll(0.1)
            if msg is None:
                continue
            if msg.error():
                continue
            batch.append(msg)
        
        if not batch:
            continue
        
        # iterating each message
        for msg in batch:
            raw_text = msg.value().decode("utf-8", errors="replace")
            try:
                # converted message value into json format
                print(f"msg: {msg}\n")
                print(f"raw_text: {raw_text}\n")
                print(f"msg.value(): {msg.value()}\n")
                parse_json_data = parse_json(msg.value())
                print(f"parse_json_data: {parse_json_data}\n")
                # validating the payload with topic using our own defined pydantic model settings
                payload = parse_json_data.get("payload")
                print(f"payload: {payload}\n")
                validated = validate_payload(msg.topic(), payload)
                print(f"validated: {validated}\n")
                # adding some extra key-value pairs
                enriched = {
                    **validated,
                    "transformed_at": datetime.now(timezone.utc).isoformat(),
                    "source_topic": msg.topic(),
                    "source_partition": msg.partition(),
                    "source_offset": msg.offset(),
                }
                out_topic = target_topic(msg.topic())
                key = validated.get("id", f"{msg.partition()}-{msg.offset()}")
                # publishing data into another topic
                print(f"out_topic: {out_topic}, key: {key}")
                # just storing the message Buffers messages in memory
                # Batches them for efficiency
                producer.produce(
                    topic=out_topic,
                    key=str(key).encode("utf-8"),
                    value=json.dumps(enriched, default=str).encode("utf-8"),
                )
            except (json.JSONDecodeError, ValidationError, ValueError) as exc:
                # if any exception occured then logger showing error on console
                # storing topic details into dead letter topic queue for further detailed analysis
                logger.error(
                    "Validation/parse failed topic=%s partition=%s offset=%s err=%s",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    exc,
                )
                send_dlq(
                    producer=producer,
                    source_topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    raw_value=raw_text,
                    err=str(exc),
                )
        
        if batch:
            # all buffered batches messages are send to kafka in one network call
            producer.flush()
            # commit the batches message in one shot even if message processing is succesed/failed
            consumer.commit()


if __name__ == "__main__":
    run()
