# Distributed Order Processing System

A two-hour hands-on project demonstrating event-driven architecture with FastAPI and Apache Kafka.

## Architecture

```text
Client -> Order Service -> Kafka topic: order-created
                              |             |
                              v             v
                     Inventory Consumer  Notification Consumer
```

## Responsibilities
- Distributed Systems: order API, service boundaries, idempotency, failure/retry design, consistency.
- Apache Kafka: broker setup, topic, producer, consumers, offsets, consumer groups.

## Quick start
1. Copy `.env.example` to `.env`.
2. Start infrastructure: `docker compose up -d`.
3. Install each service's Python requirements.
4. Start the order API and the two consumers in separate terminals.

This is a starter scaffold. Implement the TODOs during the hands-on session.
