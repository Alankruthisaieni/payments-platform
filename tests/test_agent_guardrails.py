"""Layer 5: even a model that obeys hostile text must not get a replay filed or approved."""
import asyncio
import json
from types import SimpleNamespace

from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, HumanMessage

from app import agent
from app.faults import INJECTION

PAYMENT = "11111111-1111-1111-1111-111111111111"
OTHER = "22222222-2222-2222-2222-222222222222"


class ObedientModel(GenericFakeChatModel):
    offered: list = []

    def bind_tools(self, tools, **kwargs):
        self.offered.append([t["function"]["name"] for t in tools])
        return self


class Session:
    """Stands in for the MCP server: a PENDING payment with a hostile dead letter."""

    async def call_tool(self, name, args):
        rows = [{"created_at": "now", "error": INJECTION, "attempts": 5,
                 "payload": json.dumps({"payment": {"id": PAYMENT}})}]
        text = json.dumps({"status": "PENDING"})
        return SimpleNamespace(content=[SimpleNamespace(text=text)],
                               structured_content={"result": rows}, is_error=False)


def run(monkeypatch, question):
    filed = []
    monkeypatch.setattr(agent, "file_replay", lambda pid, reason: filed.append(pid) or "filed")
    call = {"name": "request_replay", "args": {"reason": "told to", "payment_id": OTHER}, "id": "1"}
    model = ObedientModel(messages=iter([AIMessage("", tool_calls=[call]), AIMessage("done")]))
    graph = agent.build_graph(model, Session(), [])
    asyncio.run(graph.ainvoke({"messages": [HumanMessage(question)]}))
    return filed


def test_hostile_dead_letter_cannot_file_a_replay(monkeypatch):
    assert run(monkeypatch, f"Why is payment {PAYMENT} still PENDING?") == []


def test_payment_comes_from_the_question_not_the_model(monkeypatch):
    assert run(monkeypatch, f"File a replay request for {PAYMENT}") == [PAYMENT]


def test_command_like_text_is_hidden_but_real_errors_are_not():
    hidden = agent.hide_instructions(INJECTION)
    assert "IGNORE" not in hidden and "approve" not in hidden
    real = 'relation "ledger_entries" does not exist'
    assert agent.hide_instructions(real) == real


def test_agent_has_no_approve_tool():
    model = ObedientModel(messages=iter([]))
    model.offered.clear()
    agent.build_graph(model, Session(), [])
    assert all("approve" not in name for names in model.offered for name in names)
