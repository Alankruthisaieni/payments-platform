# Payment REJECTED by a business rule

Severity: low (the system is working correctly)

## Symptoms
- Status is REJECTED with a failure_reason: insufficient funds, unknown account,
  or currency mismatch.
- No ledger entries exist. No money moved.

## Fix
1. Tell the client the failure_reason.
2. After they correct the problem, they create a new payment with a new order_id and a new
   Idempotency-Key.

## Do not
- Do not replay the event. A rejected payment is final.
- Do not change balances or the status by hand.
