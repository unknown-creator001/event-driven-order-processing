# Event-Driven Order Processing

Project 8 · Implement a durable transactional outbox, publish JSON events to Kafka, consume idempotently and route poison messages to a dead-letter topic.

## Starter branch

Implement the TODOs in the supplied service or processing classes. Tests compile but intentionally fail until implemented.

## Learning workflow

The **main** branch contains the tested reference. The **starter** branch contains commented TODOs in key business methods. Read LEARNING.md and API.md before implementing. Make your own branch from starter, work milestone by milestone, and consult main only after attempting the task. Starter tests are expected to fail until implemented.

Requirements: Java 17+, Maven 3.9 recommended, Git, Docker with Compose v2. These projects use Spring Boot 4.0.10 and real local infrastructure. Docker downloads images; Maven downloads dependencies on first run.

    git clone https://github.com/unknown-creator001/event-driven-order-processing.git
    cd event-driven-order-processing
    git switch starter
    git switch -c my-learning

    docker compose up -d --wait
    mvn test
    mvn spring-boot:run

API: http://localhost:8080, broker: localhost:9092. Use API.md and inspect outbox/inbox SQL.

Run mvn verify to compile, integrate-test and package. Run main to inspect the reference. GitHub Actions verifies main and compiles starter. Stop containers when finished (down -v deletes local test data).

## Boundaries

One deployable Spring app hosts producer and consumer roles to keep the lab simple; Kafka and PostgreSQL are actual networked infrastructure. A shared database simulates order and fulfillment state. One development broker is not fault tolerant, and the sample does not guarantee exactly-once delivery.

This is an educational, localhost-only project. Use synthetic data and never expose it publicly with demo credentials. Do not mistake the reference for a deployed production service.
