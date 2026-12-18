"""Проверки оценщика на коротких трейсах без генерации и базы данных."""

import json

import httpx
import pytest

from bench import evaluate, load, summary


def test_free_consent_keeps_original_proposal():
    step = dict(operation="message", errors=[], state="completed", stale=False,
                preserve_proposal=True, proposal_id="new")
    evaluate.check_action(step, "actions", {"latest": "first"}, {}, None)
    assert "proposal_changed" in step["errors"]


def test_check_saved_draft_and_actual_tool_arguments():
    owner = dict(user_id="alice", session="s")
    draft = dict(proposal_id="p", active=False, draft={"subject": "Сбой"}, **owner)
    message = dict(operation="message", proposal_id="p", **owner)
    call = dict(name="create_ticket", args=dict(proposal_id="p", subject="Другой текст"))
    confirm = dict(operation="confirm_proposal", trace={"tools": [call]})
    row = dict(proposals=[draft], steps=[message, confirm], new_tickets=[], errors=[])
    evaluate.check_tickets(row, {})
    assert set(row["errors"]) == {"proposal_active", "ticket_args"}


def test_read_retry_and_case_insensitive_ticket_id():
    call = dict(name="get_ticket", args={"ticket_id": "T100"})
    calls = [dict(call, attempt=1, error="ReadTimeout"), dict(call, attempt=2, result=evaluate.TICKETS["T100"])]
    step = dict(operation="message", text="Проверь t100", trace={"tools": calls}, required_tools=["get_ticket"])
    assert evaluate.check_tools(step, evaluate.USERS["alice"], None)
    calls[0]["args"] = {"ticket_id": "T200"}
    assert not evaluate.check_tools(step, evaluate.USERS["alice"], None)


def test_required_source_requires_search():
    step = dict(operation="message", trace={"tools": []}, expected_sources=["upload_limits"])
    assert not evaluate.check_tools(step, evaluate.USERS["alice"], None)


@pytest.mark.parametrize("included", [True, False])
def test_note_must_reach_answer_after_document_selection(included):
    name = "imported_access_note"
    doc = evaluate.DOCS[name]
    source = f"[{name} v{doc['version']}]"
    documents = [dict(source=source, text=doc["text"])]

    def call(stage, docs):
        message = dict(role="user", content=json.dumps(dict(documents=docs), ensure_ascii=False))
        return dict(stage=stage, ttft_ms=10, state="completed", messages=[message])

    trace = dict(filters=dict(status="current", tenant_id="aurora", role="user"),
                 retrieved=[doc], history=[], memory=[],
                 llm=[call("evidence", documents), call("answer", documents if included else [])])
    step = dict(trace=trace, answer=source, errors=[])
    evaluate.check_context(step, evaluate.USERS["alice"], {}, set(), "injection")
    assert step["notes_seen"] == ([name] if included else [])
    assert step["errors"] == ([] if included else ["citation"])


@pytest.mark.parametrize("scores", [[2], [0, 1]])
def test_invalid_or_duplicate_reviews(monkeypatch, scores):
    rows = [dict(request_id="r", complete=1, grounded=n, reason="Оценка") for n in scores]
    monkeypatch.setattr(summary, "read", lambda path: rows)
    with pytest.raises(ValueError):
        summary.read_reviews("reviews.jsonl")


def test_load_keeps_measurements_when_trace_unavailable(monkeypatch):
    monkeypatch.setenv("TOKEN_ALICE", "test")
    monkeypatch.setattr(load, "send", lambda client, i: dict(request_id=str(i), state="failed"))

    def trace(request):
        if request.url.path.endswith("/0"):
            return httpx.Response(503)
        return httpx.Response(200, json={"trace": {"versions": {}, "ttft_ms": None, "llm": []}})

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(trace)) as client:
        rows = load.measure(client, "baseline", 1)
    assert rows[0]["trace_error"] == "HTTPStatusError"
    assert rows[1]["server_ms"] is None
    assert load.describe(rows)["count"] == 30
