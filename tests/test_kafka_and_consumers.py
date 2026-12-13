import importlib.util
from pathlib import Path
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[1]

# Load inventory.py
inv_spec = importlib.util.spec_from_file_location(
    "inventory_module", ROOT / "services" / "inventory-service" / "inventory.py"
)
inventory_module = importlib.util.module_from_spec(inv_spec)
inv_spec.loader.exec_module(inventory_module)

# Load notification consumer.py
notif_spec = importlib.util.spec_from_file_location(
    "notification_consumer", ROOT / "services" / "notification-service" / "consumer.py"
)
notification_consumer = importlib.util.module_from_spec(notif_spec)
notif_spec.loader.exec_module(notification_consumer)


class FakeInventoryCursor:
    def __init__(self, db):
        self.db = db
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        q = " ".join(query.split()).upper()
        if "FROM PROCESSED_EVENTS" in q:
            event_id = params[0]
            self._result = {"1": 1} if event_id in self.db["processed_events"] else None
        elif "SELECT STOCK FROM PRODUCTS" in q:
            product_id = params[0]
            stock = self.db["products"].get(product_id)
            self._result = {"stock": stock} if stock is not None else None
        elif q.startswith("UPDATE PRODUCTS SET STOCK = STOCK -"):
            qty, product_id = params
            self.db["products"][product_id] -= qty
        elif q.startswith("UPDATE ORDERS SET STATUS ="):
            status, order_id = params
            self.db["orders"][str(order_id)] = status
        elif q.startswith("INSERT INTO PROCESSED_EVENTS"):
            event_id, _order_id = params
            self.db["processed_events"].add(event_id)

    def fetchone(self):
        return self._result


class FakeInventoryConn:
    def __init__(self, db):
        self.db = db
        self.committed = False

    def cursor(self):
        return FakeInventoryCursor(self.db)

    def commit(self):
        self.committed = True


def test_inventory_reserves_stock_and_confirms_order():
    order_id = str(uuid4())
    db = {
        "products": {"product-1": 10},
        "orders": {order_id: "CREATED"},
        "processed_events": set(),
    }
    conn = FakeInventoryConn(db)
    event = {
        "event_id": "evt-1",
        "order_id": order_id,
        "product_id": "product-1",
        "quantity": 3,
    }

    result = inventory_module.process_order_event(conn, event)
    assert result == "CONFIRMED"
    assert db["products"]["product-1"] == 7
    assert db["orders"][order_id] == "CONFIRMED"
    assert "evt-1" in db["processed_events"]


def test_inventory_insufficient_stock_prevents_negative():
    order_id = str(uuid4())
    db = {
        "products": {"product-3": 2},
        "orders": {order_id: "CREATED"},
        "processed_events": set(),
    }
    conn = FakeInventoryConn(db)
    event = {
        "event_id": "evt-2",
        "order_id": order_id,
        "product_id": "product-3",
        "quantity": 5,
    }

    result = inventory_module.process_order_event(conn, event)
    assert result == "FAILED_INSUFFICIENT_STOCK"
    assert db["products"]["product-3"] == 2
    assert db["orders"][order_id] == "FAILED_INSUFFICIENT_STOCK"


def test_inventory_duplicate_event_ignored():
    order_id = str(uuid4())
    db = {
        "products": {"product-1": 10},
        "orders": {order_id: "CREATED"},
        "processed_events": {"evt-dup"},
    }
    conn = FakeInventoryConn(db)
    event = {
        "event_id": "evt-dup",
        "order_id": order_id,
        "product_id": "product-1",
        "quantity": 4,
    }

    result = inventory_module.process_order_event(conn, event)
    assert result == "DUPLICATE"
    assert db["products"]["product-1"] == 10


def test_inventory_invalid_event_raises():
    conn = FakeInventoryConn({"products": {}, "orders": {}, "processed_events": set()})
    with pytest.raises(ValueError):
        inventory_module.process_order_event(conn, {"order_id": "bad"})


def test_notification_formatting_and_invalid_message():
    msg = notification_consumer.format_notification(
        {
            "order_id": "123",
            "customer_id": "cust-7",
            "product_id": "product-42",
            "quantity": 2,
        }
    )
    assert "123" in msg
    assert "cust-7" in msg

    # Should not crash on invalid JSON or missing fields
    notification_consumer.handle_message(b"not-valid-json")
    notification_consumer.handle_message(b'{"product_id": "p1"}')
