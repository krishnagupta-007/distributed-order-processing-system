from datetime import datetime, timezone
from pathlib import Path
import sys
from unittest.mock import MagicMock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

ORDER_SERVICE_DIR = Path(__file__).resolve().parents[1] / "services" / "order-service"
sys.path.insert(0, str(ORDER_SERVICE_DIR))

from app.main import app  # noqa: E402


class FakeCursor:
    def __init__(self, store):
        self.store = store
        self._result = None
        self._results = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        q = " ".join(query.split()).upper()
        if q.startswith("SELECT 1"):
            self._result = {"?column?": 1}
        elif "FROM ORDERS WHERE IDEMPOTENCY_KEY" in q:
            key = params[0]
            order_id = self.store["idempotency"].get(key)
            self._result = self.store["orders"].get(order_id) if order_id else None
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
            self.store["orders"][str(order_id)] = row
            self.store["idempotency"][key] = str(order_id)
            self._result = row
        elif "FROM ORDERS WHERE ORDER_ID" in q:
            order_id = str(params[0])
            self._result = self.store["orders"].get(order_id)
        elif "FROM ORDERS ORDER BY CREATED_AT DESC" in q:
            limit = params[0]
            rows = sorted(
                self.store["orders"].values(),
                key=lambda r: r["created_at"],
                reverse=True,
            )
            self._results = rows[:limit]

    def fetchone(self):
        return self._result

    def fetchall(self):
        return self._results


class FakeConnection:
    def __init__(self, store):
        self.store = store
        self.committed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return FakeCursor(self.store)

    def commit(self):
        self.committed = True


def make_store():
    return {"orders": {}, "idempotency": {}}


def test_health_check_success():
    store = make_store()
    with patch("app.main.get_db_connection", return_value=FakeConnection(store)):
        client = TestClient(app)
        resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "healthy"
    assert resp.json()["database"] == "connected"


def test_health_check_db_unavailable():
    with patch("app.main.get_db_connection", side_effect=RuntimeError("db down")):
        client = TestClient(app)
        resp = client.get("/health")
    assert resp.status_code == 503


def test_create_and_get_order():
    store = make_store()
    mock_publish = MagicMock()

    with patch("app.main.get_db_connection", side_effect=lambda: FakeConnection(store)), \
         patch("app.main.publish_order_created", mock_publish):
        client = TestClient(app)
        create_resp = client.post(
            "/orders",
            json={
                "customer_id": "cust-1",
                "product_id": "product-1",
                "quantity": 2,
                "idempotency_key": "idem-1",
            },
        )
        assert create_resp.status_code == 201
        data = create_resp.json()
        assert data["customer_id"] == "cust-1"
        assert data["status"] == "CREATED"
        mock_publish.assert_called_once()

        get_resp = client.get(f"/orders/{data['order_id']}")
        assert get_resp.status_code == 200
        assert get_resp.json()["order_id"] == data["order_id"]


def test_duplicate_order_idempotency():
    store = make_store()
    mock_publish = MagicMock()

    with patch("app.main.get_db_connection", side_effect=lambda: FakeConnection(store)), \
         patch("app.main.publish_order_created", mock_publish):
        client = TestClient(app)
        payload = {
            "customer_id": "cust-1",
            "product_id": "product-1",
            "quantity": 1,
            "idempotency_key": "same-key",
        }
        r1 = client.post("/orders", json=payload)
        r2 = client.post("/orders", json=payload)

    assert r1.status_code == 201
    assert r2.status_code == 201
    assert r1.json()["order_id"] == r2.json()["order_id"]
    # Kafka event should only be published once
    mock_publish.assert_called_once()


def test_invalid_order_request():
    client = TestClient(app)
    resp = client.post(
        "/orders",
        json={
            "customer_id": "cust-1",
            "product_id": "product-1",
            "quantity": 0,
            "idempotency_key": "bad-qty",
        },
    )
    assert resp.status_code == 422


def test_get_order_not_found_and_invalid_uuid():
    store = make_store()
    with patch("app.main.get_db_connection", side_effect=lambda: FakeConnection(store)):
        client = TestClient(app)
        resp_404 = client.get(f"/orders/{uuid4()}")
        resp_400 = client.get("/orders/not-a-uuid")
    assert resp_404.status_code == 404
    assert resp_400.status_code == 400


def test_list_orders():
    store = make_store()
    oid = str(uuid4())
    store["orders"][oid] = {
        "order_id": oid,
        "customer_id": "cust-2",
        "product_id": "product-2",
        "quantity": 3,
        "idempotency_key": "k2",
        "status": "CREATED",
        "created_at": datetime.now(timezone.utc),
    }
    with patch("app.main.get_db_connection", side_effect=lambda: FakeConnection(store)):
        client = TestClient(app)
        resp = client.get("/orders")
    assert resp.status_code == 200
    assert len(resp.json()) == 1
    assert resp.json()[0]["order_id"] == oid
