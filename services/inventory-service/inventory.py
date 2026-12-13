import logging
from uuid import UUID

logger = logging.getLogger("inventory-service")


def validate_order_event(event: dict) -> None:
    """Validate that an order-created event has all required fields."""
    if not isinstance(event, dict):
        raise ValueError("Event payload must be a JSON object")

    required_fields = ("event_id", "order_id", "product_id", "quantity")
    for field in required_fields:
        if field not in event or event[field] is None:
            raise ValueError(f"Missing required field: {field}")

    # Validate UUID format for order_id
    UUID(str(event["order_id"]))

    quantity = event["quantity"]
    if not isinstance(quantity, int) or quantity <= 0:
        raise ValueError("Quantity must be a positive integer")


def process_order_event(conn, event: dict) -> str:
    """
    Process an order-created event inside a PostgreSQL transaction.

    Returns one of:
    - "DUPLICATE": event_id was already processed
    - "CONFIRMED": stock reserved and order marked CONFIRMED
    - "FAILED_INSUFFICIENT_STOCK": not enough stock, order marked FAILED_INSUFFICIENT_STOCK
    """
    validate_order_event(event)

    event_id = str(event["event_id"])
    order_id = UUID(str(event["order_id"]))
    product_id = str(event["product_id"])
    quantity = int(event["quantity"])

    with conn.cursor() as cur:
        # 1. Idempotency check: skip if this event was already processed
        cur.execute(
            "SELECT 1 FROM processed_events WHERE event_id = %s",
            (event_id,),
        )
        if cur.fetchone():
            logger.info("Skipping duplicate event_id=%s for order_id=%s", event_id, order_id)
            return "DUPLICATE"

        # 2. Check product stock (lock row to prevent concurrent negative stock)
        cur.execute(
            "SELECT stock FROM products WHERE product_id = %s FOR UPDATE",
            (product_id,),
        )
        product = cur.fetchone()

        if product and product["stock"] >= quantity:
            cur.execute(
                "UPDATE products SET stock = stock - %s WHERE product_id = %s",
                (quantity, product_id),
            )
            new_status = "CONFIRMED"
            logger.info(
                "Reserved %d of %s for order_id=%s (remaining stock: %d)",
                quantity,
                product_id,
                order_id,
                product["stock"] - quantity,
            )
        else:
            available = product["stock"] if product else 0
            new_status = "FAILED_INSUFFICIENT_STOCK"
            logger.warning(
                "Insufficient stock for order_id=%s (product=%s, requested=%d, available=%d)",
                order_id,
                product_id,
                quantity,
                available,
            )

        # 3. Update order status
        cur.execute(
            """
            UPDATE orders
            SET status = %s, updated_at = CURRENT_TIMESTAMP
            WHERE order_id = %s
            """,
            (new_status, order_id),
        )

        # 4. Record event as processed
        cur.execute(
            "INSERT INTO processed_events (event_id, order_id) VALUES (%s, %s)",
            (event_id, order_id),
        )

    conn.commit()
    return new_status
