# Layer 1: API, idempotency, transactional outbox

## Flow
    client -> POST /payments -> [ one DB transaction: key + payment + outbox row ] -> 201
                                        relay -> reads outbox -> Kafka -> marks published

Read in this order: schema.sql, schemas.py, payments.py, main.py, relay.py, tests.

## Problem 1: the client retries
The server saves a payment, the network drops the response, the client sends it again.
Fix: the client sends an Idempotency-Key. We INSERT it under a primary key.

- Why not "SELECT, then INSERT if missing"? Two requests can both see "missing".
- What does the second concurrent request do? Its INSERT waits for the first transaction.
  If that commits, it gets no row back and replays the stored response. If it rolls back,
  the second one proceeds.
- Why store a hash of the body? Same key with a different amount is a client bug: return 422.
- Why scope by client? Two clients may pick the same key.
- This relies on PostgreSQL's default READ COMMITTED isolation.

## Problem 2: the dual write
We must save the payment AND tell Kafka. No transaction spans both.

- Commit then publish: a crash in between loses the event.
- Publish then commit: a failed commit announces a payment that doesn't exist.
- Outbox: write the event as a row in the same transaction. A relay publishes it later.

Guarantee: at-least-once, NOT exactly-once. The relay can crash after Kafka acknowledges and
before COMMIT. So every consumer deduplicates on event_id (layer 2).

## Interview questions (answer aloud before reading on)
1. Why integer minor units? Floats can't represent 0.1 exactly.
2. What is SKIP LOCKED for? Several relays can work without picking the same rows.
3. Does that keep ordering? Not across several relays. One relay publishes in outbox id order,
   which is close to, but not strictly, commit order. Strict per-account order needs one relay
   per partition of keys, or change data capture (Debezium).
4. What if one event can never be published? It blocks those behind it. That is the
   "stuck outbox" incident the agent will diagnose. attempts and last_error are its evidence.
5. Why message_key = payer account? Same key goes to the same Kafka partition, so it stays ordered.
6. acks=all? The leader waits for the in-sync replicas. With one broker (local) that is just one.
7. Why `def` and not `async def`? The database driver calls block; in `async def` they would
   freeze the event loop.
8. Liveness vs readiness? Liveness: restart me. Readiness: don't send me traffic.

## Exercises
- Delete "FOR UPDATE SKIP LOCKED", run two relays, explain what can happen.
- Stop Kafka, make a payment, inspect the outbox table, start Kafka again.

## Not production-ready yet (say this honestly)
No authentication (X-Client-Id is trusted), no migrations tool, no metrics, no cleanup of old
keys and outbox rows, no backoff in the relay, the relay holds a transaction open while publishing.
