# Ledger consumer stopped: messages wait in Kafka

Severity: high (money is not moving)

## Symptoms
- Payments stay PENDING.
- The outbox backlog is 0.
- Consumer lag for group "ledger" is above 0 and not going down.

## Confirm
    docker compose ps -a ledger
    docker compose logs --tail 50 ledger

## Fix
    docker compose start ledger

The consumer continues from its last committed offset. A repeated message is ignored.

## Verify
- Consumer lag returns to 0.
- The payment becomes SUCCEEDED or REJECTED.

## Escalate
- If the ledger keeps restarting, check that PostgreSQL and Kafka are healthy, and keep the logs.

## Do not
- Do not move the consumer offset by hand. Skipped payments would stay PENDING.
