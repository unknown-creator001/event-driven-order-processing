# Project 8 — Event-driven order processing

## Architecture

    POST -> order + outbox (one DB transaction)
              |
         scheduled relay -> Kafka topic (key=orderId)
                               |
                       consumer group
                               |
                     inbox + fulfillment (one DB transaction)
                               |
                      bounded retry / DLT

A topic has partitions; records with the same key normally route to the same partition. Consumers in a group share partitions. Ordering is per partition, NOT global. Producer idempotence limits broker-level retry duplicates but does not fix a database/Kafka dual-write crash. Outbox and inbox are separate patterns.

## Milestone 1 — Accept and persist

Implement OrderService.submit in starter. Insert order and versioned event payload in one transaction. Do not publish directly. Use HTTP 202 to represent asynchronous processing. Verify outbox row before running relay.

## Milestone 2 — Relay

Implement OutboxRelay.publishPending. Read at most 10 unpublished rows with FOR UPDATE SKIP LOCKED. Send with key=order UUID, await bounded broker acknowledgement, then mark published. On failure throw unchecked exception. Draw the crash before send, after send/before mark, and after commit. Explain why a crash after send produces duplicates and why long DB locks are a tradeoff.

## Milestone 3 — Consumer deduplication

Implement EventProcessor.process. Claim event ID using unique inbox constraint. Duplicate -> no-op. Update order and insert one fulfillment job in same transaction; if failure, rollback marker. A different duplicate event ID for same order cannot make another job because business key is unique. Listener acknowledges after the transaction, so offset failures can redeliver.

## Milestone 4 — Failure handling

Read KafkaConfiguration. Retry transient failures twice with bounded backoff. Invalid schema goes to DLT; the consumer must not loop forever. Run mvn test to verify real broker delivery, duplicate processing, inbox rollback and poison-message recovery. Use API.md to pause broker and inspect pending outbox.

## Extensions

- Add metrics for oldest outbox age, pending count, consumer lag and DLT count.
- Implement an operator-controlled DLT replay tool with schema validation.
- Separate order and fulfillment services/databases; replace the demo shared-order UPDATE with a resulting event. Consider event ordering/versioning.
- Design safe outbox cleanup/lease and batch-size tuning.

## Completion gate

- [ ] Explain at-least-once, key/partition/group/offset, outbox and inbox.
- [ ] Demonstrate business idempotence even after duplicate delivery.
- [ ] Explain bounded retries, DLT inspection and why replay needs deduplication.
- [ ] Run integration tests using real Kafka and Postgres; implement one extension.
