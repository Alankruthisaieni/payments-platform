# Dead letter: the ledger failed to process a valid payment

Severity: high (this payment will stay PENDING until someone acts)

## Symptoms
- The dead letter list has a PaymentCreated event with an error such as a database error.
- The payment is still PENDING. It is not retried automatically.

## Fix
1. Read the error and fix its cause first (for example a missing table or a permission).
   In a local fault drill only: docker compose run --rm mcp python -m app.faults repair-ledger
2. Check the payment is still PENDING.
3. Get approval from a second person, then send the same event again:

       docker compose exec postgres psql -U postgres -d payments

       UPDATE outbox SET published_at = NULL
       WHERE payload->'payment'->>'id' = 'PAYMENT-ID';

   Expect "UPDATE 1". "UPDATE 0" means the ID did not match.

## Verify
- The payment becomes SUCCEEDED (with one debit and one credit entry) or REJECTED.
- The old dead letter row stays as history.

## Do not
- Never change the payment status or balances by hand.
- Do not create a new payment. The customer could be charged twice.
