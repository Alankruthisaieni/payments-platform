# Relay stopped: payments stay PENDING, outbox has unsent events

Severity: high (no new payment can complete)

## Symptoms
- Payments stay PENDING.
- The outbox backlog is above 0 and growing, with attempts = 0.
- Consumer lag is 0.

## Confirm
    docker compose ps -a relay
    docker compose logs --tail 50 relay

## Fix
1. If the logs show a Kafka connection error, follow "Kafka unavailable" first.
2. Start the relay:

       docker compose start relay

## Verify
- The outbox backlog returns to 0.
- The payment becomes SUCCEEDED or REJECTED.

## Do not
- Do not set published_at by hand. The relay sends waiting events itself.
- Do not ask the client to make a new payment. The saved one will be processed.
