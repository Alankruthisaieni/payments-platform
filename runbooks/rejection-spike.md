# Rejection spike: many payments are REJECTED in a short time

Severity: medium (the ledger works, but many customers cannot pay)

## Symptoms
- Rejection statistics show a spike compared with the previous window.
- One failure_reason usually dominates.

## Fix
Act on the main reason:
- insufficient funds: often one payer or one client retrying. Check who is sending, and tell them.
- unknown account: a client is probably sending wrong account IDs. Contact the client team.
  Check for a recent release or a missing account.
- currency mismatch: a client is sending the wrong currency. Contact the client team.

## Verify
- The rejection count returns to its usual level in the next window.

## Do not
- Do not replay rejected payments. A rejection is final.
- Do not change balances or statuses by hand.
