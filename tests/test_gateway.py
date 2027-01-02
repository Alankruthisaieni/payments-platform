"""Layer 6: masking, retry, fallback and the daily limit, with fake models."""
import asyncio

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from app.gateway import Gateway, Masker, ModelUnavailable


class ApiError(Exception):
    def __init__(self, code):
        self.code = code


class Model:
    def __init__(self, *replies):
        self.replies, self.seen = list(replies), []

    async def ainvoke(self, messages):
        self.seen.append(messages)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


class Log:
    def __init__(self, circuits=None):
        self.rows = []
        self.circuits = circuits or {}

    def circuit(self, model):
        return self.circuits.get(model, "closed")

    def calls_today(self):
        return len(self.rows)

    def record(self, model, outcome, seconds):
        self.rows.append((model, outcome))


def call(models, limit=100, masker=None, messages=None, circuits=None):
    waits = []

    async def sleep(seconds):
        waits.append(seconds)

    log = Log(circuits)
    gateway = Gateway(models, log, masker, limit, sleep)
    reply = asyncio.run(gateway.ainvoke(messages or [HumanMessage("hello")]))
    return reply, log, waits


def test_account_names_are_hidden_from_the_model_and_restored():
    model = Model(AIMessage("ACCOUNT_1 was not charged"))
    history = [HumanMessage("did alice pay?"),
               ToolMessage('{"payer_account": "alice", "payee_account": "carol"}',
                           tool_call_id="1")]
    reply, _, _ = call([("m", model)], masker=Masker(["alice"]), messages=history)
    sent = " ".join(m.content for m in model.seen[0])
    assert "alice" not in sent and "carol" not in sent
    assert reply.content == "alice was not charged"


def test_busy_model_is_retried_with_backoff():
    model = Model(ApiError(503), ApiError(503), AIMessage("ok"))
    reply, log, waits = call([("m", model)])
    assert reply.content == "ok" and waits == [2, 4]
    assert log.rows == [("m", "error 503"), ("m", "error 503"), ("m", "ok")]


def test_wrong_key_or_model_is_not_retried_and_falls_back():
    reply, log, waits = call([("a", Model(ApiError(404))), ("b", Model(AIMessage("ok")))])
    assert reply.content == "ok" and waits == []
    assert log.rows == [("a", "error 404"), ("b", "ok")]


def test_all_models_failing_is_reported():
    with pytest.raises(ModelUnavailable):
        call([("a", Model(ApiError(400))), ("b", Model(ApiError(400)))])


def test_open_circuit_skips_the_broken_model():
    broken = Model()
    reply, log, _ = call([("a", broken), ("b", Model(AIMessage("ok")))], circuits={"a": "open"})
    assert reply.content == "ok" and broken.seen == [] and log.rows == [("b", "ok")]


def test_half_open_circuit_allows_one_try():
    reply, log, waits = call([("a", Model(ApiError(503))), ("b", Model(AIMessage("ok")))],
                             circuits={"a": "half-open"})
    assert waits == [] and log.rows == [("a", "error 503"), ("b", "ok")]


def test_last_model_is_tried_even_when_its_circuit_is_open():
    reply, _, _ = call([("a", Model(AIMessage("ok")))], circuits={"a": "open"})
    assert reply.content == "ok"


def test_dropped_connection_is_retried():
    class RemoteProtocolError(Exception):
        pass

    reply, _, waits = call([("m", Model(RemoteProtocolError(), AIMessage("ok")))])
    assert reply.content == "ok" and waits == [2]


def test_daily_limit_stops_the_call():
    model = Model(AIMessage("ok"))
    with pytest.raises(ModelUnavailable, match="daily limit"):
        call([("m", model)], limit=0)
    assert model.seen == []
