
import json
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer
from pydantic import ValidationError
from libs.common.config import settings
from libs.common.logger import get_logger
from libs.common.schemas import OrderEvent, PaymentEvent

# getting logger object
logger = get_logger("transformer")


# this function return producer instances based on given configurations
def make_producer() -> KafkaProducer:
    return KafkaProducer(
        # server attach
        bootstrap_servers=settings.kafka_bootstrap_servers,
        # if all replicas acknowledge about delivered the messages
        acks="all",
        retries=5,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    )


# this function return consumer instances based on given configurations
def make_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        # list of topics passed for subscribing (to consume the message)
        *settings.transformer_topics,
        # server attach
        bootstrap_servers=settings.kafka_bootstrap_servers,
        # consumer group id
        group_id=settings.transformer_group_id,
        # once any consumer consume message then consumer have to commit the message manually only
        enable_auto_commit=False,
        # message will be consume from begining
        auto_offset_reset="earliest",
    )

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
    producer: KafkaProducer,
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
    producer.send(settings.transformer_dlq_topic, value=dlq_payload)



def run() -> None:

    # logger information will be print on console
    logger.info("Transformer started. Topics=%s", settings.transformer_topics)

    producer = make_producer()
    consumer = make_consumer()
    
    # infinte loop
    while True:

        # consumer polling the records in given batches size
        batch = consumer.poll(timeout_ms=1500, max_records=200)

        # if batche empty loop continue to fetch again data
        if not batch:
            continue
        
        # if batches data found
        # each (Topic + Partition) : Having list of messages
        for tp, messages in batch.items():
            print(f"TP: {tp}")
            # iterating each message
            for msg in messages:
                raw_text = msg.value.decode("utf-8", errors="replace")
                try:
                    # converted message value into json format
                    print(f"msg: {msg}")
                    print(f"raw_text: {raw_text}")
                    print(f"msg.value: {msg.value}")
                    payload = parse_json(msg.value)
                    print(f"payload: {payload}")
                    # validating the payload with topic using our own defined pydantic model settings
                    validated = validate_payload(msg.topic, payload)
                    # adding some extra key-value pairs
                    enriched = {
                        **validated,
                        "transformed_at": datetime.now(timezone.utc).isoformat(),
                        "source_topic": msg.topic,
                        "source_partition": msg.partition,
                        "source_offset": msg.offset,
                    }
                    out_topic = target_topic(msg.topic)
                    key = validated.get("id", f"{msg.partition}-{msg.offset}")
                    # publishing data into another topic
                    print(f"out_topic: {out_topic}, key: {key}")
                    # just storing the message Buffers messages in memory
                    # Batches them for efficiency
                    producer.send(out_topic, key=key, value=enriched)
                except (json.JSONDecodeError, ValidationError, ValueError) as exc:
                    # if any exception occured then logger showing error on console
                    # storing topic details into dead letter topic queue for further detailed analysis
                    logger.error(
                        "Validation/parse failed topic=%s partition=%s offset=%s err=%s",
                        msg.topic,
                        msg.partition,
                        msg.offset,
                        exc,
                    )
                    send_dlq(
                        producer=producer,
                        source_topic=msg.topic,
                        partition=msg.partition,
                        offset=msg.offset,
                        raw_value=raw_text,
                        err=str(exc),
                    )
        # all buffered batches messages are send to kafka in one network call
        producer.flush()
        # commit the batches message in one shot even if message processing is succesed/failed
        consumer.commit()


if __name__ == "__main__":
    run()
