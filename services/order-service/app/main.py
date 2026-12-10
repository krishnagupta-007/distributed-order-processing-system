from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from uuid import uuid4

app = FastAPI(title="Order Service")

class OrderRequest(BaseModel):
    customer_id: str
    product_id: str
    quantity: int

@app.get("/health")
def health():
    return {"status": "ok", "service": "order-service"}

@app.post("/orders", status_code=201)
def create_order(payload: OrderRequest):
    if payload.quantity < 1:
        raise HTTPException(status_code=400, detail="quantity must be positive")

    order = {
        "order_id": str(uuid4()),
        **payload.model_dump(),
        "status": "created",
    }

    # TODO: persist order, then publish an order-created event to Kafka.
    return {"message": "Order accepted; Kafka publishing is TODO", "order": order}
