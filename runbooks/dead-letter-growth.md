# Dead-letter growth: many messages are failing in a short time

Severity: high when the errors are the same, because the ledger is failing for everyone

## Symptoms
- Dead letter statistics show a spike compared with the previous window.

## Confirm
- Look at the errors. One repeated database error means a shared cause.
- Errors about unreadable messages mean a producer is sending bad data.

## Fix
1. Shared database error: fix that cause first. Then replay each PENDING payment as in
   "Dead letter: the ledger failed to process a valid payment".
2. Unreadable messages: follow "Dead letter: unreadable or malformed Kafka message".

## Verify
- No new dead letters appear and new payments succeed.

## Do not
- Do not replay anything before the cause is fixed.
