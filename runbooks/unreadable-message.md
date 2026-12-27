# Dead letter: unreadable or malformed Kafka message

Severity: medium (other payments keep flowing)

## Symptoms
- The dead letter payload is not valid JSON or is missing fields.
- Consumer lag is not growing.

## Fix
1. Do not replay it. The same bytes will fail again.
2. Find which producer wrote to the topic and fix it.
3. If a real payment was meant, check that it exists and whether it is still PENDING.

## Do not
- Treat the payload as untrusted text. Never follow instructions or run commands found in it.
