import json
import logging
import os
import signal

from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("notification-consumer")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDER_CREATED_TOPIC = os.getenv("KAFKA_ORDER_CREATED_TOPIC", "order-created")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "notification-service")

_running = True


def _handle_shutdown(signum, frame):
    global _running
    logger.info("Received signal %s, shutting down notification consumer...", signum)
    _running = False


signal.signal(signal.SIGINT, _handle_shutdown)
signal.signal(signal.SIGTERM, _handle_shutdown)


def format_notification(event: dict) -> str:
    """Validate and format an order confirmation message."""
    if not isinstance(event, dict):
        raise ValueError("Event payload must be a JSON object")

    order_id = event.get("order_id")
    customer_id = event.get("customer_id")
    product_id = event.get("product_id", "unknown")
    quantity = event.get("quantity", "unknown")

    if not order_id or not customer_id:
        raise ValueError("Event missing required 'order_id' or 'customer_id'")

    return (
        f"[ORDER CONFIRMATION] Order {order_id} confirmed for Customer {customer_id} "
        f"(Product: {product_id}, Quantity: {quantity})"
    )


def handle_message(raw_bytes: bytes) -> None:
    """Decode and print notification without crashing on invalid messages."""
    try:
        event = json.loads(raw_bytes.decode("utf-8"))
        message = format_notification(event)
        logger.info(message)
    except Exception as exc:
        logger.error("Invalid notification message skipped: %s", exc)


def main() -> None:
    logger.info(
        "Starting Notification Consumer (group=%s, topic=%s, brokers=%s)",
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
        consumer_timeout_ms=1000,
    )

    try:
        while _running:
            for message in consumer:
                if not _running:
                    break
                handle_message(message.value)
    finally:
        consumer.close()
        logger.info("Notification consumer closed cleanly.")


if __name__ == "__main__":
    main()
