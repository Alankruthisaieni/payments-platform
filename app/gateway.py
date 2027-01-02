"""Layer 6: every model call goes through here.

mask -> circuit breaker -> budget -> call (retry) -> fallback model -> log -> unmask
"""
import asyncio
import json
import os
import re
import time

import psycopg

from app.config import settings

ATTEMPTS = 3         # tries per model
WAIT_SECONDS = 2     # then 4: exponential backoff
TEMPORARY = {429, 500, 502, 503, 504}
BREAKER_FAILURES = 3  # this many failures in a row open the circuit
COOLDOWN_SECONDS = 300  # how long a broken model is skipped
ACCOUNT_FIELD = re.compile(r'"(?:payer_account|payee_account|account_id)"\s*:\s*"([^"\\]+)"')


class ModelUnavailable(Exception):
    """No model could answer. The message says why, in words fit for the engineer."""


def status_code(exc: BaseException | None) -> int | None:
    """The HTTP status of a model error, looking through wrapped exceptions."""
    while exc is not None:
        code = getattr(exc, "code", None) or getattr(exc, "status_code", None)
        if isinstance(code, int):
            return code
        exc = exc.__cause__
    return None


def is_temporary(exc: Exception) -> bool:
    """Worth trying again? Busy servers and timeouts are; a wrong key or model name is not."""
    code = status_code(exc)
    if code is not None:
        return code in TEMPORARY
    name = type(exc).__name__
    network = ("Timeout", "Connect", "Protocol")  # Protocol: the server dropped the connection
    return isinstance(exc, (TimeoutError, ConnectionError)) or any(word in name for word in network)


class Masker:
    """Swaps account names for ACCOUNT_1, ACCOUNT_2... and back."""

    def __init__(self, known_accounts=()):
        self.tokens: dict[str, str] = {}
        for name in known_accounts:
            self._add(name)

    def _add(self, name: str) -> None:
        if name not in self.tokens and not name.startswith("ACCOUNT_"):
            self.tokens[name] = f"ACCOUNT_{len(self.tokens) + 1}"

    def mask(self, text: str) -> str:
        for name in ACCOUNT_FIELD.findall(text):
            self._add(name)
        for name, token in self.tokens.items():
            text = re.sub(rf"(?<![\w-]){re.escape(name)}(?![\w-])", token, text, flags=re.I)
        return text

    def unmask(self, text: str) -> str:
        for name, token in sorted(self.tokens.items(), key=lambda item: -len(item[1])):
            text = re.sub(rf"{token}(?!\d)", lambda _: name, text)
        return text


def change_text(message, change):
    """A copy of the message with `change` applied to its text and tool arguments only."""
    content = message.content
    if isinstance(content, str):
        content = change(content)
    else:  # a list of blocks; leave signatures and other fields alone
        content = [
            {**block, "text": change(block["text"])}
            if isinstance(block, dict) and "text" in block
            else change(block) if isinstance(block, str) else block
            for block in content
        ]
    update = {"content": content}
    calls = getattr(message, "tool_calls", None)
    if calls:
        update["tool_calls"] = [
            # The runbook search sends its text to Google too, so it stays masked.
            call if call["name"] == "search_runbooks"
            else {**call, "args": json.loads(change(json.dumps(call["args"])))}
            for call in calls
        ]
    extra = getattr(message, "additional_kwargs", None) or {}
    if "function_call" in extra:
        function_call = extra["function_call"]
        update["additional_kwargs"] = {**extra, "function_call": {
            **function_call, "arguments": change(function_call.get("arguments", ""))}}
    return message.model_copy(update=update)


class DbLog:
    """Call log in PostgreSQL; the daily limit counts its rows.

    If the database cannot be reached the call is still allowed: an on-call assistant
    must keep working during an incident.
    """

    def calls_today(self) -> int:
        try:
            with psycopg.connect(settings.database_url, connect_timeout=5) as conn:
                return conn.execute(
                    "SELECT count(*) FROM llm_calls WHERE at >= date_trunc('day', now())"
                ).fetchone()[0]
        except psycopg.Error as exc:
            print(f"!! could not check the daily limit: {exc}")
            return 0

    def circuit(self, model: str) -> str:
        """closed: use it. open: skip it. half-open: the wait is over, try it once."""
        try:
            with psycopg.connect(settings.database_url, connect_timeout=5) as conn:
                rows = conn.execute(
                    "SELECT outcome, at > now() - make_interval(secs => %s) FROM llm_calls "
                    "WHERE model = %s ORDER BY id DESC LIMIT %s",
                    (COOLDOWN_SECONDS, model, BREAKER_FAILURES),
                ).fetchall()
        except psycopg.Error as exc:
            print(f"!! could not check the circuit breaker: {exc}")
            return "closed"
        if len(rows) < BREAKER_FAILURES or any(outcome == "ok" for outcome, _ in rows):
            return "closed"
        return "open" if rows[0][1] else "half-open"

    def record(self, model: str, outcome: str, seconds: float) -> None:
        try:
            with psycopg.connect(settings.database_url, connect_timeout=5) as conn:
                conn.execute(
                    "INSERT INTO llm_calls (model, outcome, seconds) VALUES (%s, %s, %s)",
                    (model, outcome, round(seconds, 2)),
                )
        except psycopg.Error as exc:
            print(f"!! could not log the model call: {exc}")


def known_accounts() -> list[str]:
    try:
        with psycopg.connect(settings.database_url, connect_timeout=5) as conn:
            return [row[0] for row in conn.execute("SELECT id FROM accounts ORDER BY id")]
    except psycopg.Error as exc:
        print(f"!! could not load account names: {exc}")
        return []


class Gateway:
    """Looks like a LangChain model to the agent: bind_tools(), then ainvoke()."""

    def __init__(self, models, log=None, masker=None, daily_limit=None, sleep=asyncio.sleep,
                 tools=None):
        self.models = models  # [(name, model)], first choice first
        self.log = log or DbLog()
        self.masker = masker or Masker()
        self.daily_limit = (int(os.getenv("LLM_DAILY_LIMIT") or 200)
                            if daily_limit is None else daily_limit)
        self.sleep = sleep
        self.tools = tools

    def bind_tools(self, tools):
        bound = [(name, model.bind_tools(tools)) for name, model in self.models]
        return Gateway(bound, self.log, self.masker, self.daily_limit, self.sleep, tools)

    async def ainvoke(self, messages):
        masked = [change_text(m, self.masker.mask) for m in messages]
        if os.getenv("LLM_DEBUG"):
            print(f"-> gateway sends: {str(masked[-1].content)[:600]}")
        for index, (name, model) in enumerate(self.models):
            circuit = self.log.circuit(name)
            # The last model is always tried: skipping it would leave nothing to ask.
            if circuit == "open" and index < len(self.models) - 1:
                print(f"-> gateway: {name} skipped, circuit is open")
                continue
            tries = 1 if circuit == "half-open" else ATTEMPTS
            for attempt in range(1, tries + 1):
                if self.log.calls_today() >= self.daily_limit:
                    raise ModelUnavailable(f"the daily limit of {self.daily_limit} calls is used up")
                started = time.monotonic()
                try:
                    reply = await model.ainvoke(masked)
                except Exception as exc:
                    problem = str(status_code(exc) or type(exc).__name__)
                    self.log.record(name, f"error {problem}", time.monotonic() - started)
                    print(f"-> gateway: {name} failed ({problem}), attempt {attempt}")
                    if not is_temporary(exc) or attempt == tries:
                        break  # next model
                    await self.sleep(WAIT_SECONDS * 2 ** (attempt - 1))
                else:
                    self.log.record(name, "ok", time.monotonic() - started)
                    return change_text(reply, self.masker.unmask)
        raise ModelUnavailable("every model failed")
