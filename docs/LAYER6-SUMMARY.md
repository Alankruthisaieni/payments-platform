# Layer 6: LLM gateway

## What it does
Every model call of the agent goes through `app/gateway.py`, so limits, privacy and failure
handling are written once.

## Steps of one call
| Step | What happens |
|---|---|
| Mask | Account names become `ACCOUNT_1`, `ACCOUNT_2` |
| Limit | Stops when today's calls reach `LLM_DAILY_LIMIT` (default 200) |
| Retry | Up to 3 tries for busy or timeout errors, waiting 2s then 4s |
| Circuit breaker | After 3 failures in a row a model is skipped for 5 minutes, then tried once |
| Fallback | `GEMINI_FALLBACK_MODEL` is used when the first model fails |
| Log | Model, outcome and seconds go to the `llm_calls` table |
| Unmask | Real names are put back in the reply |

If no model answers, the agent returns the status it checked in code and points to the runbooks.

## Try it
    docker compose run --rm -e LLM_DEBUG=1 agent python -m app.agent "Why is payment <id> PENDING?"
    docker compose run --rm -e GEMINI_MODEL=no-such-model agent python -m app.agent "..."
    docker compose run --rm -e LLM_DAILY_LIMIT=0 agent python -m app.agent "..."

## Known limits
- Only account names are masked, not amounts, IDs or order numbers.
- Runbook search and indexing call the embedding model directly, not through the gateway.
- Both models are from one provider, so a provider outage takes both.
- The limit counts calls, not tokens or money, and parallel runs could pass it slightly.
- If the database is unreachable, the limit and log are skipped.
- No answer cache: payment state changes, so an old answer could be wrong.
- The circuit breaker reads `llm_calls`, so it does not work if the database is unreachable.
