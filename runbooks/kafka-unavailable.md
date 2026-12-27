# Kafka unavailable: relay cannot publish and consumer lag cannot be read

Severity: high (no new payment can complete)

## Symptoms
- Unsent outbox events with attempts above 0 and a connection or timeout error in last_error.
- Reading consumer lag returns an error.
- The relay may have crashed if Kafka was down when it started.

## Confirm
    docker compose ps -a kafka
    docker compose logs --tail 50 kafka

## Fix
1. Start Kafka and wait until it is healthy:

       docker compose start kafka

2. Start the services that depend on it:

       docker compose start relay ledger

## Verify
- The outbox backlog returns to 0 and consumer lag returns to 0.

## Do not
- Do not remove the Kafka container (for example with "docker compose down"). This setup keeps
  Kafka data inside the container, and events already marked as published are not sent again.
