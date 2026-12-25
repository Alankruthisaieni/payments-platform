## Layer 2: Ledger Consumer

**In one line:** take each payment event and move the money once, safely.

**Files:** `app/consumer.py`, `app/ledger.py`, `tests/test_ledger.py`

### Flow

1. Consumer reads an event from Kafka.
2. In **one transaction**, the ledger records the event ID, locks the accounts, checks the rules and moves the money.
3. Consumer commits the offset only after that.

### Key concepts

| Term | Simple meaning | In this project |
|---|---|---|
| Idempotent consumer | A repeated event changes nothing | `processed_events` table |
| Double-entry bookkeeping | Every payment has a debit and a credit that add to zero | `ledger_entries` table |
| Row locking | Others wait while we use the row | `FOR UPDATE` |
| Deadlock prevention | Always lock accounts in the same order | `ORDER BY id` |
| Manual offset commit | We tell Kafka "done" ourselves | `consumer.commit()` |
| Exponential backoff | Wait longer before each retry | 1, 2, 4, 8 seconds |
| Dead letter | A message set aside for a person to check | `dead_letters` table |

### Outcomes

| Case | Result |
|---|---|
| Rules pass | `SUCCEEDED` |
| Unknown account, currency mismatch or low balance | `REJECTED`, not retried |
| Same event again | `DUPLICATE` |
| Unreadable message or unknown payment | dead letter at once |
| Unexpected error | 5 tries, then dead letter |
| Database down | not dead-lettered, read again |

### Known limitations

- No API to create accounts or add money; demo accounts are seeded in `schema.sql`.
- Opening balances have no ledger entries.
- A dead-lettered payment stays `PENDING`.

### Say it in the interview

> "The consumer is idempotent. In one transaction it records the event ID, locks both accounts and writes a debit and a credit, then commits the Kafka offset."
