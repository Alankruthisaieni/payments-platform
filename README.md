    docker compose up --build

    curl -i -X POST localhost:8000/payments \
      -H 'Content-Type: application/json' \
      -H 'Idempotency-Key: order-1001' -H 'X-API-Key: demo-shop1' \
      -d '{"order_id":"ORD-1","payer_account":"alice","payee_account":"bob","amount_minor":5000,"currency":"INR"}'

Run the curl twice: same id, and `idempotent-replayed: true` the second time.

Watch the event arrive:

    docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 --topic payments.created --from-beginning

Tests need a throwaway database (they TRUNCATE tables):

    docker compose up -d postgres
    docker compose exec postgres createdb -U postgres payments_test
    python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
    pip install -r requirements-dev.txt
    pytest

Study guide: docs/LAYER1.md. Plan: docs/PLAN.md.

## Architecture

### Layer 1: Payment API and outbox

```mermaid
flowchart LR
    C[Client] -->|POST /payments| A[FastAPI]
    A -->|one transaction| DB[("PostgreSQL<br/>payments, idempotency_keys, outbox")]
    R[Relay] -->|read unpublished rows| DB
    R -->|publish| K[["Kafka: payments.created"]]
    R -->|mark published| DB
```

Summary: [docs/LAYER1-SUMMARY.md](docs/LAYER1-SUMMARY.md)

### Layer 2: Ledger consumer

```mermaid
flowchart TD
    K[["Kafka: payments.created"]] --> P{"Message readable?"}
    P -->|no| DL[("dead_letters")]
    P -->|yes| E{"Event already processed?"}
    E -->|yes| D[DUPLICATE]
    E -->|no| V{"Rules pass?"}
    V -->|no| X[REJECTED]
    V -->|yes| S["Debit and credit<br/>SUCCEEDED"]
    D --> O[Commit offset]
    X --> O
    S --> O
    DL --> O
```

Unexpected errors are retried with backoff and go to `dead_letters` after 5 tries. An unknown payment goes there at once. If the database is down, the offset is not committed and the message is read again.

Summary: [docs/LAYER2-SUMMARY.md](docs/LAYER2-SUMMARY.md)

### Layer 3: Read-only MCP tools

```mermaid
flowchart LR
    U[On-call engineer] --> C["MCP client<br/>mcp_try.py (AI agent in layer 4)"]
    C -->|stdio| S["MCP server<br/>mcp_server.py"]
    S -->|read-only queries| DB[("PostgreSQL")]
    S -->|offsets and lag| K[["Kafka"]]
    F[faults.py] -.->|break on purpose| DB
    F -.->|bad message| K
```

Summary: [docs/LAYER3-SUMMARY.md](docs/LAYER3-SUMMARY.md)

### Layer 4: AI on-call agent and runbook search

```mermaid
flowchart TD
    Q[Question] --> C["check (code)<br/>payment status and failure history"]
    C -->|unknown payment ID| E[Answer]
    C -->|otherwise| M["model (Gemini)"]
    M -->|tool requested| T["tools (MCP, read-only)"]
    T --> M
    M -->|no tool requested| E
    T -->|search_runbooks| V[("pgvector: runbooks")]
    R["runbooks/*.md"] -.->|app.runbooks indexes| V
```

Summary: [docs/LAYER4-SUMMARY.md](docs/LAYER4-SUMMARY.md)

### Layer 5: Guardrails, approval and audit

```mermaid
flowchart TD
    G["AI agent<br/>(operator key)"] -->|"POST /replays, only when asked"| A[FastAPI]
    H[Operator] -->|POST /replays| A
    P[Approver] -->|approve or reject| A
    A --> K{"API key, role and<br/>payment checks pass?"}
    K -->|no| X[Refused]
    K -->|request| W[("replay_requests: WAITING")]
    K -->|"approved by a second identity"| O[("outbox: send event again")]
    A -->|"requests, decisions, refusals"| L[("audit_log<br/>hash chain")]
```

Summary: [docs/LAYER5-SUMMARY.md](docs/LAYER5-SUMMARY.md)

### Layer 6: LLM gateway

```mermaid
flowchart TD
    A[AI agent] --> B{"Daily limit left?"}
    B -->|no| F["Answer without AI:<br/>checked status and runbooks"]
    B -->|yes| M[Mask account names]
    M --> P["Primary model<br/>retry with backoff"]
    P -->|fails| S["Fallback model<br/>retry with backoff"]
    P -->|ok| U[Unmask]
    S -->|ok| U
    S -->|fails| F
    P -.-> L[("llm_calls")]
    S -.-> L
```

Summary: [docs/LAYER6-SUMMARY.md](docs/LAYER6-SUMMARY.md)
