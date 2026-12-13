import importlib.util
import json
from pathlib import Path
import sys
from unittest.mock import patch

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "order-service"))

from app.main import app  # noqa: E402

inv_spec = importlib.util.spec_from_file_location(
    "inventory_module", ROOT / "services" / "inventory-service" / "inventory.py"
)
inventory_module = importlib.util.module_from_spec(inv_spec)
inv_spec.loader.exec_module(inventory_module)

notif_spec = importlib.util.spec_from_file_location(
    "notification_consumer", ROOT / "services" / "notification-service" / "consumer.py"
)
notification_consumer = importlib.util.module_from_spec(notif_spec)
notif_spec.loader.exec_module(notification_consumer)


class SharedCursor:
    def __init__(self, db):
        self.db = db
        self._result = None
        self._results = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        q = " ".join(query.split()).upper()
        if q == "SELECT 1":
            self._result = {"?column?": 1}
        elif "FROM ORDERS WHERE IDEMPOTENCY_KEY" in q:
            oid = self.db["idempotency"].get(params[0])
            self._result = self.db["orders"].get(oid) if oid else None
        elif q.startswith("INSERT INTO ORDERS"):
            order_id, customer_id, product_id, quantity, key, status, created_at = params
            row = {
                "order_id": order_id,
                "customer_id": customer_id,
                "product_id": product_id,
                "quantity": quantity,
                "idempotency_key": key,
                "status": status,
                "created_at": created_at,
            }
            self.db["orders"][str(order_id)] = row
            self.db["idempotency"][key] = str(order_id)
            self._result = row
        elif "FROM ORDERS WHERE ORDER_ID" in q:
            self._result = self.db["orders"].get(str(params[0]))
        elif "FROM PROCESSED_EVENTS" in q:
            self._result = {"1": 1} if params[0] in self.db["processed_events"] else None
        elif "SELECT STOCK FROM PRODUCTS" in q:
            stock = self.db["products"].get(params[0])
            self._result = {"stock": stock} if stock is not None else None
        elif q.startswith("UPDATE PRODUCTS SET STOCK = STOCK -"):
            qty, product_id = params
            self.db["products"][product_id] -= qty
        elif q.startswith("UPDATE ORDERS SET STATUS ="):
            status, order_id = params
            self.db["orders"][str(order_id)]["status"] = status
        elif q.startswith("INSERT INTO PROCESSED_EVENTS"):
            self.db["processed_events"].add(params[0])

    def fetchone(self):
        return self._result

    def fetchall(self):
        return self._results


class SharedConnection:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return SharedCursor(self.db)

    def commit(self):
        pass


def test_end_to_end_order_workflow(caplog):
    db = {
        "orders": {},
        "idempotency": {},
        "products": {"product-42": 10},
        "processed_events": set(),
    }
    kafka_bus = []

    def fake_publish(event: dict):
        kafka_bus.append(event)

    with patch("app.main.get_db_connection", side_effect=lambda: SharedConnection(db)), \
         patch("app.main.publish_order_created", side_effect=fake_publish):
        client = TestClient(app)

        # 1. Create order via POST /orders
        resp = client.post(
            "/orders",
            json={
                "customer_id": "customer-7",
                "product_id": "product-42",
                "quantity": 3,
                "idempotency_key": "e2e-key-1",
            },
        )
        assert resp.status_code == 201
        order = resp.json()
        assert order["status"] == "CREATED"
        assert len(kafka_bus) == 1

        # 2. Inventory Service consumes the event
        event = kafka_bus[0]
        inv_status = inventory_module.process_order_event(SharedConnection(db), event)
        assert inv_status == "CONFIRMED"
        assert db["products"]["product-42"] == 7

        # 3. Notification Service independently consumes the same event
        with caplog.at_level("INFO"):
            notification_consumer.handle_message(json.dumps(event).encode("utf-8"))
        assert any(order["order_id"] in rec.message for rec in caplog.records)

        # 4. Retrieve order via GET /orders/{order_id} -> status is now CONFIRMED
        get_resp = client.get(f"/orders/{order['order_id']}")
        assert get_resp.status_code == 200
        assert get_resp.json()["status"] == "CONFIRMED"
