# Kafka topics

## `order-created`
- Purpose: broadcast newly created order events.
- Suggested partitions: 3 for the local demo.
- Consumers: `inventory-service` and `notification-service`.
- Use a different consumer group for each service so both receive every event.

Example event:
```json
{
  "event_id": "unique-event-id",
  "order_id": "order-123",
  "customer_id": "customer-7",
  "product_id": "product-42",
  "quantity": 2,
  "status": "created"
}
```

For this local single-broker setup, replication factor is 1. It demonstrates Kafka basics, not production high availability.
