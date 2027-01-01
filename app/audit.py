"""Layer 5: an audit log where each entry carries a fingerprint (hash) of the one before.

Editing or removing an entry in the middle breaks the chain. It does not stop a database admin
from rewriting the whole log, or from deleting the newest entries.
"""
import hashlib
import json
from datetime import datetime, timezone

from psycopg.types.json import Jsonb

FIRST_HASH = "0" * 64


def fingerprint(prev_hash: str, at: str, actor: str, action: str, details: dict) -> str:
    text = json.dumps([prev_hash, at, actor, action, details], sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()


def record(conn, actor: str, action: str, details: dict) -> None:
    """Call inside the same transaction as the change, so both are saved or neither."""
    conn.execute("SELECT pg_advisory_xact_lock(2)")  # one writer at a time keeps one chain
    last = conn.execute("SELECT hash FROM audit_log ORDER BY id DESC LIMIT 1").fetchone()
    prev_hash = last["hash"] if last else FIRST_HASH
    at = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO audit_log (at, actor, action, details, prev_hash, hash) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (at, actor, action, Jsonb(details), prev_hash,
         fingerprint(prev_hash, at, actor, action, details)),
    )


def verify(conn) -> dict:
    prev_hash = FIRST_HASH
    rows = conn.execute("SELECT * FROM audit_log ORDER BY id").fetchall()
    for row in rows:
        expected = fingerprint(prev_hash, row["at"], row["actor"], row["action"], row["details"])
        if row["prev_hash"] != prev_hash or row["hash"] != expected:
            return {"ok": False, "entries": len(rows), "first_broken_id": row["id"]}
        prev_hash = row["hash"]
    return {"ok": True, "entries": len(rows), "first_broken_id": None}
