import logging
import os
from datetime import datetime, timezone
from typing import Optional
from uuid import UUID, uuid4

import psycopg
from fastapi import FastAPI, HTTPException, Query
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from app.kafka_producer import publish_order_created

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("order-service")

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://orders:orders@localhost:5432/orders",
)

app = FastAPI(title="Distributed Order Processing System")


class OrderRequest(BaseModel):
    customer_id: str = Field(min_length=1)
    product_id: str = Field(min_length=1)
    quantity: int = Field(gt=0)
    idempotency_key: str = Field(min_length=1)


def get_db_connection() -> psycopg.Connection:
    """Create a new PostgreSQL connection with dict rows."""
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def serialize_order(row: dict) -> dict:
    """Convert database types (UUID, datetime) to JSON-serializable strings."""
    return {
        "order_id": str(row["order_id"]),
        "customer_id": row["customer_id"],
        "product_id": row["product_id"],
        "quantity": row["quantity"],
        "idempotency_key": row["idempotency_key"],
        "status": row["status"],
        "created_at": (
            row["created_at"].isoformat()
            if isinstance(row["created_at"], datetime)
            else str(row["created_at"])
        ),
    }


@app.get("/health")
def health_check():
    """Health check endpoint that also verifies PostgreSQL connectivity."""
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        return {
            "status": "healthy",
            "service": "Order Service",
            "database": "connected",
        }
    except Exception as exc:
        logger.error("Health check failed: %s", exc)
        raise HTTPException(status_code=503, detail="Database unavailable")


@app.post("/orders", status_code=201)
def create_order(request: OrderRequest):
    """Create a new order, persist it to PostgreSQL, and publish to Kafka."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            # Basic idempotency: return existing order if key was already used
            cur.execute(
                """
                SELECT order_id, customer_id, product_id, quantity,
                       idempotency_key, status, created_at
                FROM orders
                WHERE idempotency_key = %s
                """,
                (request.idempotency_key,),
            )
            existing = cur.fetchone()
            if existing:
                logger.info(
                    "Duplicate request for idempotency_key=%s; returning existing order %s",
                    request.idempotency_key,
                    existing["order_id"],
                )
                return serialize_order(existing)

            order_id = uuid4()
            created_at = datetime.now(timezone.utc)

            cur.execute(
                """
                INSERT INTO orders (
                    order_id, customer_id, product_id, quantity,
                    idempotency_key, status, created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING order_id, customer_id, product_id, quantity,
                          idempotency_key, status, created_at
                """,
                (
                    order_id,
                    request.customer_id,
                    request.product_id,
                    request.quantity,
                    request.idempotency_key,
                    "CREATED",
                    created_at,
                ),
            )
            row = cur.fetchone()
        conn.commit()

    order = serialize_order(row)

    # Publish order-created event to Kafka
    event = {
        "event_id": str(uuid4()),
        "order_id": order["order_id"],
        "customer_id": order["customer_id"],
        "product_id": order["product_id"],
        "quantity": order["quantity"],
        "status": order["status"],
    }
    try:
        publish_order_created(event)
    except Exception as exc:
        logger.error("Failed to publish Kafka event for order %s: %s", order["order_id"], exc)

    return order


@app.get("/orders/{order_id}")
def get_order(order_id: str):
    """Retrieve a single order by its UUID."""
    try:
        parsed_id = UUID(order_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid order_id format")

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT order_id, customer_id, product_id, quantity,
                       idempotency_key, status, created_at
                FROM orders
                WHERE order_id = %s
                """,
                (parsed_id,),
            )
            row = cur.fetchone()

    if not row:
        raise HTTPException(status_code=404, detail="Order not found")

    return serialize_order(row)


@app.get("/orders")
def list_orders(limit: int = Query(default=50, ge=1, le=200)):
    """List recent orders."""
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT order_id, customer_id, product_id, quantity,
                       idempotency_key, status, created_at
                FROM orders
                ORDER BY created_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            rows = cur.fetchall()

    return [serialize_order(row) for row in rows]
