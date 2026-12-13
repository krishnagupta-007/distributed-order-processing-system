# Distributed Order Processing System

A beginner-to-intermediate Distributed Order Processing System built with **FastAPI**, **PostgreSQL**, **Apache Kafka**, and **Docker Compose**.

> **Note:** This project uses a single Kafka broker (`replication factor = 1`) for local development and demonstration. It is not a production high-availability setup.

## Architecture

```text
Client
  │
  ▼
Order Service (FastAPI) ──► PostgreSQL (orders, products, processed_events)
  │
  │ publishes JSON event to topic: order-created
  ▼
Apache Kafka (Single Broker)
  ├──► Consumer Group: inventory-service    ──► Inventory Consumer (reserves stock & updates order status)
  └──► Consumer Group: notification-service ──► Notification Consumer (prints order confirmation)
```

## Team Responsibilities

- **Developer 1 (Distributed Systems / Order Service):**
  - `database/schema.sql` — PostgreSQL schema (`orders`, `products`, `processed_events`)
  - `services/order-service/app/main.py` — FastAPI endpoints, validation, idempotency, PostgreSQL persistence
  - `services/order-service/requirements.txt` — Order Service dependencies
- **Developer 2 (Apache Kafka & Consumers):**
  - `kafka/topics.md` — Topic and event contract documentation
  - `services/order-service/app/kafka_producer.py` — Kafka producer for `order-created`
  - `services/inventory-service/inventory.py` & `consumer.py` — Stock reservation, duplicate-event protection, retry handling
  - `services/notification-service/consumer.py` — Independent consumer group printing order confirmations
- **Shared:**
  - `docker-compose.yml`, `README.md`, `tests/`

## Technology Stack

- Python 3.12+
- FastAPI
- PostgreSQL 16
- Apache Kafka 3.9 (`kafka-python`)
- Docker Compose
- Pytest

## Folder Structure

```text
.
├── database/
│   └── schema.sql
├── kafka/
│   └── topics.md
├── services/
│   ├── order-service/
│   │   ├── app/
│   │   │   ├── __init__.py
│   │   │   ├── kafka_producer.py
│   │   │   └── main.py
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   ├── inventory-service/
│   │   ├── consumer.py
│   │   ├── inventory.py
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   └── notification-service/
│       ├── consumer.py
│       ├── Dockerfile
│       └── requirements.txt
├── tests/
│   ├── test_order_service.py
│   └── test_kafka_and_consumers.py
├── docker-compose.yml
└── README.md
```

## Setup & Docker Commands

Start all services (PostgreSQL, Kafka, Order Service, Inventory Service, Notification Service):

```bash
docker compose up --build -d
```

Check running containers and logs:

```bash
docker compose ps
docker compose logs -f order-service
docker compose logs -f inventory-service
docker compose logs -f notification-service
```

Stop all services:

```bash
docker compose down
```

## API Endpoints

- `GET /health` — Health check (verifies PostgreSQL connectivity)
- `POST /orders` — Create a new order (idempotent via `idempotency_key`)
- `GET /orders/{order_id}` — Retrieve an order by UUID
- `GET /orders` — List recent orders

### Example API Requests

Create an order:

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "customer-7",
    "product_id": "product-42",
    "quantity": 2,
    "idempotency_key": "order-req-001"
  }'
```

Retrieve an order:

```bash
curl http://localhost:8000/orders/<order_id>
```

List orders:

```bash
curl http://localhost:8000/orders
```

## Testing Instructions

Run the automated Pytest suite:

```bash
pytest -v
```

## Distributed Systems Concepts Demonstrated

1. **Event-Driven Architecture:** Order Service decouples order creation from downstream stock reservation and notifications using Kafka.
2. **Consumer Groups:** `inventory-service` and `notification-service` use separate consumer groups so both receive every `order-created` event independently.
3. **Idempotency:**
   - API level: `idempotency_key` prevents duplicate orders on client retries.
   - Consumer level: `processed_events` prevents deducting inventory twice if Kafka delivers an event more than once.
4. **Concurrency & Data Integrity:** `SELECT ... FOR UPDATE` and `CHECK (stock >= 0)` prevent negative inventory.
5. **Graceful Shutdown & Retries:** Consumers handle `SIGINT`/`SIGTERM` cleanly and retry transient database errors.
