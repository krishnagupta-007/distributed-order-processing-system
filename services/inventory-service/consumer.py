import json
import logging
import os
import signal
import time

import psycopg
from kafka import KafkaConsumer
from psycopg.rows import dict_row

from inventory import process_order_event

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("inventory-consumer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDER_CREATED_TOPIC = os.getenv("KAFKA_ORDER_CREATED_TOPIC", "order-created")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "inventory-service")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://orders:orders@localhost:5432/orders",
)

_running = True


def _handle_shutdown(signum, frame):
    global _running
    logger.info("Received signal %s, shutting down inventory consumer...", signum)
    _running = False


signal.signal(signal.SIGINT, _handle_shutdown)
signal.signal(signal.SIGTERM, _handle_shutdown)


def process_with_retry(event: dict, max_retries: int = 3) -> str:
    """Retry transient database errors before giving up on a message."""
    for attempt in range(1, max_retries + 1):
        try:
            with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
                return process_order_event(conn, event)
        except ValueError:
            # Invalid payload should not be retried
            raise
        except Exception as exc:
            logger.warning(
                "Attempt %d/%d failed for order_id=%s: %s",
                attempt,
                max_retries,
                event.get("order_id"),
                exc,
            )
            if attempt == max_retries:
                raise
            time.sleep(1)


def main() -> None:
    logger.info(
        "Starting Inventory Consumer (group=%s, topic=%s, brokers=%s)",
        CONSUMER_GROUP,
        ORDER_CREATED_TOPIC,
        KAFKA_BOOTSTRAP_SERVERS,
    )
    consumer = KafkaConsumer(
        ORDER_CREATED_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    try:
        while _running:
            for message in consumer:
                if not _running:
                    break
                try:
                    process_with_retry(message.value)
                except ValueError as exc:
                    logger.error("Invalid event skipped: %s", exc)
                except Exception as exc:
                    logger.error("Failed to process event after retries: %s", exc)
    finally:
        consumer.close()
        logger.info("Inventory consumer closed cleanly.")


if __name__ == "__main__":
    main()
