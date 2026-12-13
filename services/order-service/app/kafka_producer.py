import json
import logging
import os
from typing import Optional

from kafka import KafkaProducer

logger = logging.getLogger("kafka-producer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDER_CREATED_TOPIC = os.getenv("KAFKA_ORDER_CREATED_TOPIC", "order-created")

_producer: Optional[KafkaProducer] = None


def get_producer() -> KafkaProducer:
    """Lazily create and return a singleton KafkaProducer."""
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=3,
        )
    return _producer


def publish_order_created(event: dict) -> None:
    """Publish an order-created event to Kafka."""
    producer = get_producer()
    order_id = event.get("order_id")
    future = producer.send(ORDER_CREATED_TOPIC, key=order_id, value=event)
    record_metadata = future.get(timeout=10)
    logger.info(
        "Published event_id=%s for order_id=%s to topic=%s partition=%s offset=%s",
        event.get("event_id"),
        order_id,
        record_metadata.topic,
        record_metadata.partition,
        record_metadata.offset,
    )
