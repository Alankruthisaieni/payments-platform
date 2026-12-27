## Layer 3: Read-only MCP tools and fault injection

**In one line:** give an on-call assistant safe ways to investigate, and a way to practise on real failures.

**Files:** `app/mcp_server.py`, `app/mcp_try.py`, `app/faults.py`

### Key concepts

| Term | Simple meaning | In this project |
|---|---|---|
| MCP | A standard way for an AI app to discover and call tools | server and client |
| Server | Offers the tools | `mcp_server.py` |
| Client | Lists and calls them | `mcp_try.py` (the agent in layer 4) |
| stdio | The client starts the server and talks through its input and output | no network port |
| Read-only | Tools look but do not change | read-only transactions |
| Fault injection | Breaking things on purpose | `faults.py` |
| Prompt injection | Untrusted text trying to instruct the model | dead-letter payloads are data only |

### Tools

| Tool | Question it answers |
|---|---|
| `get_payment` | What happened to this payment? |
| `get_ledger_entries` | Did money move? |
| `get_outbox_backlog` | Are events stuck before Kafka? |
| `get_consumer_lag` | Is the ledger behind? |
| `list_dead_letters` | What did the ledger give up on? |

### Investigating

Start with `get_payment`. If `PENDING`: outbox backlog, then consumer lag, then dead letters.

### Commands

```bash
docker compose build mcp
docker compose run --rm mcp python -m app.mcp_try
docker compose run --rm mcp python -m app.faults bad-message
docker compose run --rm mcp python -m app.faults duplicate
docker compose run --rm mcp python -m app.faults break-ledger
docker compose run --rm mcp python -m app.faults repair-ledger
```

Other faults: `docker compose stop relay`, `stop ledger` or `stop kafka`.

### Known limitations

- No AI model is connected yet.
- The read-only setting is per connection; production should also use a read-only database user.
- Faults are for a local database only.
