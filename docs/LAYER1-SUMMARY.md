## Layer 1: Payment API

**In one line:** accept a payment safely, never create it twice, and never lose its event.

**Stack:** FastAPI, PostgreSQL, Kafka, Docker Compose

### Flow

```
Client -> API -> PostgreSQL (payments + idempotency_keys + outbox)
                      |
                    Relay -> Kafka (topic: payments.created)
```

1. Client sends `POST /payments`.
2. API saves all three rows in **one transaction** and returns `PENDING`.
3. Relay finds outbox rows where `published_at` is `NULL`.
4. Relay sends each to Kafka, then fills `published_at`.

### Key concepts

| Term | Simple meaning | In this project |
|---|---|---|
| Idempotency | Repeating a request does not repeat the payment | `Idempotency-Key` header |
| Atomic transaction | All saved, or nothing | three tables together |
| Dual-write problem | Database and Kafka can't be saved in one simple step | why we need an outbox |
| Transactional outbox | Save the event in the database first, send it later | `outbox` table |
| Polling publisher | Keeps checking for unsent events | `relay.py` |
| Row locking | Stops two relays taking the same row | `FOR UPDATE SKIP LOCKED` |
| At-least-once delivery | An event can arrive more than once | consumer must skip duplicates |
| Asynchronous processing | Reply now, finish later | status starts as `PENDING` |

### Request rules

| Request | Response |
|---|---|
| New payment | 201 |
| Same key, same body | 201, saved first response |
| Same key, different body | 422 |
| New key, same order ID (same client) | 409 |

### When something fails

| Failure | What happens |
|---|---|
| Kafka goes down while relay is running | `attempts` increases, event waits in outbox |
| Kafka is down when relay starts | relay crashes, `attempts` unchanged |
| Relay is stopped | event waits in outbox |
| Relay crashes after sending, before marking | event is sent again |

### Known limitations

- `X-Client-Id` is not verified.
- Relay has no restart policy.
- One row that always fails blocks the rows behind it.

### Say it in the interview

> "I built an idempotent payment API. It saves the payment and its event in one transaction using the transactional outbox pattern. A separate relay publishes the event to Kafka with at-least-once delivery, so consumers must handle duplicates."
