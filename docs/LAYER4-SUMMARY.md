# Layer 4: AI on-call agent and runbook search

## What it does
Answers questions such as "Why is this payment PENDING?" using live evidence, then suggests the
fix from the team's runbooks. It only reads; a person does the fix.

## Pieces
| Piece | Job |
|---|---|
| `app/agent.py` | LangGraph graph: check, model, tools |
| LangChain | Gemini client and message types |
| `app/mcp_server.py` | Eight read-only tools, including `search_runbooks` |
| `app/runbooks.py` | Embeds `runbooks/*.md` into PostgreSQL (pgvector) and holds the search query |

## Code versus prompt
- In code: payment status and failure history are read before the model runs, an unknown payment ID
  is answered without it, database access is read-only, and a step limit stops loops.
- In the prompt: the order of checks, when to stop, and how to use runbooks. The model usually
  follows these, but it is not guaranteed.

## Run
    docker compose up -d
    docker compose build agent
    docker compose run --rm agent python -m app.runbooks
    docker compose run --rm agent python -m app.agent "Why is payment <id> still PENDING?"

## Known limits
- A delay (relay or ledger stopped) leaves no history, so it cannot be explained afterwards.
- Failure history looks only at the newest 50 dead letters.
- Outbox backlog and consumer lag are totals; they do not name the waiting payment.
- No retry or fallback when the model API is busy (planned for the LLM gateway).
- No automated evaluation of the agent yet; scenarios were checked by hand.
