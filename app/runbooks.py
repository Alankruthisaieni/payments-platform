"""Layer 4: search the team's runbooks by meaning (RAG with pgvector).

python -m app.runbooks   # index, or re-index after editing a runbook
"""
from pathlib import Path

import psycopg

from app.config import settings

FOLDER = Path(__file__).resolve().parent.parent / "runbooks"
MODEL = "gemini-embedding-2"
SIZE = 768  # numbers per vector; must match the column below


def embed(text: str) -> str:
    """Text -> vector, written the way pgvector reads it: [0.1,0.2,...]."""
    from google import genai
    from google.genai import types

    with genai.Client() as client:  # reads GEMINI_API_KEY
        response = client.models.embed_content(
            model=MODEL, contents=text,  # one text per call gives one vector
            config=types.EmbedContentConfig(output_dimensionality=SIZE),
        )
    return "[" + ",".join(str(v) for v in response.embeddings[0].values) + "]"


def search_sql() -> str:
    # <=> is pgvector's cosine distance: smaller means closer in meaning.
    return (
        "SELECT name, body, round((1 - (embedding <=> %s::vector))::numeric, 3) AS similarity "
        "FROM runbooks ORDER BY embedding <=> %s::vector LIMIT %s"
    )


def index() -> int:
    files = sorted(FOLDER.glob("*.md"))
    if not files:
        raise SystemExit(f"No runbooks found in {FOLDER}")
    rows = []
    for path in files:  # embed first, so an API error leaves the old index untouched
        body = path.read_text(encoding="utf-8")
        title = body.splitlines()[0].lstrip("# ").strip()
        # The "title: ... | text: ..." form is what this model expects for documents.
        rows.append((path.stem, body, embed(f"title: {title} | text: {body}")))
    with psycopg.connect(settings.database_url) as conn:  # one transaction
        conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS runbooks "
            f"(name TEXT PRIMARY KEY, body TEXT NOT NULL, embedding vector({SIZE}) NOT NULL)"
        )
        conn.execute("DELETE FROM runbooks")  # so that deleted files disappear too
        for row in rows:
            conn.execute("INSERT INTO runbooks VALUES (%s, %s, %s::vector)", row)
    return len(rows)


if __name__ == "__main__":
    print(f"Indexed {index()} runbooks")
