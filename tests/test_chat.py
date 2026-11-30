import pytest
import requests

from app import chat
from app.chat import ChatError, ask, build_messages, system_prompt
from pipeline.config import load_config

SETTINGS = load_config()["chat"]


class Response:
    def __init__(self, status: int, body: object):
        self.status_code, self.ok, self._body = status, status < 400, body

    def json(self) -> object:
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


def answer(text: object) -> dict:
    return {"choices": [{"message": {"role": "assistant", "content": text}}]}


def test_messages_keep_the_system_prompt_and_only_the_last_turns():
    history = [{"role": r, "content": f"{r} {i}"} for i in range(5) for r in ("user", "assistant")]
    messages = build_messages("rules", history, "new question", turns=2)
    assert messages[0] == {"role": "system", "content": "rules"}
    assert [m["content"] for m in messages[1:]] == ["user 3", "assistant 3", "user 4", "assistant 4", "new question"]
    assert build_messages("rules", history, "q", turns=0) == [
        {"role": "system", "content": "rules"}, {"role": "user", "content": "q"}]


def test_ask_sends_the_model_settings_and_returns_the_answer(monkeypatch):
    sent = {}

    def post(url, headers, json, timeout):
        sent.update(url=url, headers=headers, json=json, timeout=timeout)
        return Response(200, answer("  A gate is a line across a harbor entrance.\n"))

    monkeypatch.setattr(chat.requests, "post", post)
    assert ask([{"role": "user", "content": "What is a gate?"}], SETTINGS, "key") == "A gate is a line across a harbor entrance."
    assert sent["headers"] == {"Authorization": "Bearer key"}
    assert sent["json"]["model"] == SETTINGS["model"] and sent["json"]["reasoning"] == {"enabled": False}
    assert sent["json"]["max_tokens"] == SETTINGS["max_tokens"]


@pytest.mark.parametrize("response, message", [
    (Response(429, {}), "busy"),
    (Response(502, {}), "error 502"),
    (Response(200, {"error": {"message": "upstream"}}), "no answer"),
    (Response(200, ValueError("not JSON")), "no answer"),
    (Response(200, answer("   ")), "no answer"),
    (Response(200, answer(None)), "no answer"),
])
def test_ask_turns_failures_into_messages_for_the_visitor(monkeypatch, response, message):
    monkeypatch.setattr(chat.requests, "post", lambda *a, **k: response)
    with pytest.raises(ChatError, match=message):
        ask([{"role": "user", "content": "q"}], SETTINGS, "key")


def test_ask_reports_an_unreachable_service(monkeypatch):
    def post(*args, **kwargs):
        raise requests.Timeout("slow")

    monkeypatch.setattr(chat.requests, "post", post)
    with pytest.raises(ChatError, match="could not be reached"):
        ask([{"role": "user", "content": "q"}], SETTINGS, "key")


def test_the_prompt_holds_the_rules_and_the_project_briefing():
    briefing = load_config()["paths"]["chat_context"].read_text()
    prompt = system_prompt(briefing)
    assert prompt.startswith(chat.RULES) and prompt.endswith(briefing)
    assert "only" in chat.RULES and "Never invent numbers" in chat.RULES
    assert len(briefing.split()) < 5000  # sent with every question: keep it small
