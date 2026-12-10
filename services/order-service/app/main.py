
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from uuid import uuid4
from datetime import datetime, timezone

app = FastAPI(title="Distributed Order Processing System")

orders = {}
idempotency_records = {}


class OrderRequest(BaseModel):
    customer_id: str
    product_id: str
    quantity: int = Field(gt=0)
    idempotency_key: str = Field(min_length=1)


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "Order Service"
    }


@app.post("/orders", status_code=201)
def create_order(request: OrderRequest):

    key = request.idempotency_key

    if key in idempotency_records:
        order_id = idempotency_records[key]
        return orders[order_id]

    order_id = str(uuid4())

    order = {
        "order_id": order_id,
        "customer_id": request.customer_id,
        "product_id": request.product_id,
        "quantity": request.quantity,
        "status": "CREATED",
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    orders[order_id] = order
    idempotency_records[key] = order_id

    return order


@app.get("/orders/{order_id}")
def get_order(order_id: str):

    if order_id not in orders:
        raise HTTPException(
            status_code=404,
            detail="Order not found"
        )

    return orders[order_id]
