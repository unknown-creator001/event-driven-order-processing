# API & event exercise

    curl -i -X POST http://localhost:8080/api/orders \
      -H 'Content-Type: application/json' -d '{"reference":"demo-001"}'

Expect HTTP 202 and a Location /api/orders/{id}. Poll GET there to observe ACCEPTED -> PROCESSED.
Each POST is a new test order. The event body contains eventId, orderId, type ORDER_ACCEPTED and version 1.

Inspect durable records:

    docker compose exec postgres psql -U learner -d events -c 'select id,status from orders'
    docker compose exec postgres psql -U learner -d events -c 'select id,published_at from outbox'
    docker compose exec postgres psql -U learner -d events -c 'select * from processed_events'
    docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

Stop Kafka temporarily, submit an order, resume Kafka: the outbox remains pending until acknowledged. It can be replayed. Never use this single broker setup for actual production.
