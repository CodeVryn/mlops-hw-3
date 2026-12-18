"""Имитируем модель по границе её потока. PostgreSQL, pgvector и HTTP-инструменты настоящие."""

import asyncio
import json
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import httpx
import pytest
from fastapi.testclient import TestClient
from starlette.requests import ClientDisconnect

from nimbus import app, model, tools


def headers(user="alice"):
    return {"Authorization": "Bearer " + os.environ["TOKEN_" + user.upper()]}


@pytest.fixture
def client(space, monkeypatch):
    monkeypatch.setattr(app, "SPACE", space)
    monkeypatch.setitem(model.CONFIG, "backoff_s", 0)

    async def fake(payload, record):
        if record["stage"] == "plan":
            question = json.loads(payload["messages"][-1]["content"])["question"]
            route = "memory" if "помнишь" in question else "account"
            yield json.dumps({"route": route, "service": None})
        else:
            facts = json.loads(payload["messages"][-1]["content"])["memory"]
            yield "Ваша ОС "
            yield facts.get("os", "не указана")

    monkeypatch.setattr(model, "stream_model", fake)
    with TestClient(app.app, headers=headers()) as http:
        yield http


def message(client, key="q", text="Какой у нас тариф?", session="a"):
    return client.post("/chat", json=dict(session=session, idempotency_key=key, text=text))


def saved(client, response):
    events = [json.loads(line[5:]) for line in response.iter_lines() if line.startswith("data:")]
    row = client.get("/requests/" + events[0]["request_id"]).raise_for_status().json()
    assert events[-1]["state"] == row["state"]
    return row


def test_chat_page_is_public_without_credentials(client):
    client.headers.pop("Authorization")
    for path in ("/", "/web/chat.js", "/web/chat.css", "/web/nimbus.svg"):
        response = client.get(path).raise_for_status()
        for name, value in os.environ.items():
            if name.startswith("TOKEN_") and value:
                assert value not in response.text
    assert client.get("/").headers["content-type"].startswith("text/html")
    assert client.get("/web/%2e%2e/app.py").status_code == 404


def test_browser_identifies_user_only_by_token(client):
    client.headers.pop("Authorization")
    assert client.get("/me").status_code == 401
    assert client.get("/me", headers={"Authorization": "Bearer bad"}).status_code == 401
    for user in ("alice", "boris"):
        assert client.get("/me", headers=headers(user)).json() == {"user_id": user}


def browser_login(client, username="alice", token_owner="alice"):
    return client.post("/login", headers={**headers(token_owner), "X-Nimbus-User": username})


def test_login_requires_both_username_and_token(client):
    client.headers.pop("Authorization")
    missing_name = client.post("/login", headers=headers())
    assert missing_name.status_code == 401
    assert browser_login(client, "boris").status_code == 401
    assert client.post("/login", headers={"X-Nimbus-User": "alice", "Authorization": "Bearer bad"}).status_code == 401
    assert not client.cookies
    assert client.get("/me").status_code == 401


def test_browser_session_and_logout(client):
    client.headers.pop("Authorization")
    login = browser_login(client).raise_for_status()
    cookie = login.headers["set-cookie"]
    assert "HttpOnly" in cookie and "samesite=strict" in cookie.lower()
    leaked = os.environ["TOKEN_ALICE"] in cookie + login.text
    assert not leaked
    assert client.get("/me").json() == {"user_id": "alice"}
    explicit = client.get("/me", headers=headers("boris"))
    assert explicit.json() == {"user_id": "boris"}
    assert client.get("/me", headers={"Authorization": "Bearer bad"}).status_code == 401

    client.headers["X-Nimbus-User"] = "alice"
    row = saved(client, message(client))
    assert row["user_id"] == "alice"
    leaked = client.cookies["nimbus_session"] in json.dumps(row)
    assert not leaked
    client.post("/logout").raise_for_status()
    assert not client.cookies
    client.cookies.update(login.cookies)
    assert client.get("/me").status_code == 401


def test_stale_tab_cannot_act_as_another_user(client):
    client.headers.pop("Authorization")
    browser_login(client).raise_for_status()
    client.headers["X-Nimbus-User"] = "alice"
    row = saved(client, message(client))
    browser_login(client, "boris", "boris").raise_for_status()
    assert message(client, key="other").status_code == 401
    assert client.post("/logout").status_code == 401
    client.headers.pop("X-Nimbus-User")
    assert client.post("/memory", json={"key": "os", "value": "Linux"}).status_code == 401
    assert client.post("/logout").status_code == 401
    assert client.get("/me").json() == {"user_id": "boris"}
    client.headers["X-Nimbus-User"] = "boris"
    assert client.get("/requests/" + row["request_id"]).status_code == 404
    assert saved(client, message(client))["user_id"] == "boris"


def test_expired_cookie_cannot_restore_login(client, monkeypatch):
    client.headers.pop("Authorization")
    browser_login(client).raise_for_status()
    monkeypatch.setattr("nimbus.auth.monotonic", lambda: float("inf"))
    assert client.get("/me").status_code == 401


def test_replay_conflict_owner_and_trace(client, conn):
    row = saved(client, message(client))
    assert row["answer"] == "Ваш тариф Team. Регион eu. Использовано 480 из 500 ГиБ. Свободно 20 ГиБ."
    assert row["trace"]["ttft_ms"] >= row["trace"]["queue_ms"]
    assert row["trace"]["tools"][0]["name"] == "get_account"
    assert os.environ["TOKEN_ALICE"] not in json.dumps(row)
    assert saved(client, message(client)) == row
    assert message(client, text="Другой вопрос").status_code == 409
    assert message(client, session="b").status_code == 409
    assert client.get("/requests/" + row["request_id"], headers=headers("olga")).status_code == 404
    assert conn.execute("SELECT count(*) FROM messages").fetchone()["count"] == 1
    assert client.post("/memory", headers={"Authorization": "Bearer bad"},
                       json={"key": "x", "value": "y"}).status_code == 401


def test_memory_change_invalidates_history(client):
    client.post("/memory", json={"key": "os", "value": "Linux"}).raise_for_status()
    first = saved(client, message(client, text="Что помнишь?"))
    assert first["trace"]["memory"][0]["value"] == "Linux"
    second = saved(client, message(client, key="2", text="Что помнишь?"))
    assert second["trace"]["history"][0]["answer"] == first["answer"]
    client.post("/memory", json={"key": "os", "value": None}).raise_for_status()
    third = saved(client, message(client, key="3", text="Что помнишь?"))
    assert not third["trace"]["memory"] and not third["trace"]["history"]
    assert "Linux" not in json.dumps(third)


@pytest.fixture
def draft(client, monkeypatch):
    async def planner(*args):
        return model.Plan(route="draft", service="search")

    monkeypatch.setattr(model, "structured", planner)
    return saved(client, message(client, text="Создай обращение про поиск"))["proposal_id"]


def test_confirm_exact_draft(client, conn, monkeypatch, draft):
    assert draft
    assert conn.execute("SELECT count(*) FROM tickets").fetchone()["count"] == 3
    second = saved(client, message(client, "change", "Измени описание"))
    assert draft != second["proposal_id"]

    def confirm(proposal, key, user="alice"):
        body = dict(proposal_id=proposal, session="a", idempotency_key=key)
        result = client.post("/confirm", headers=headers(user), json=body)
        return json.loads(result.text.strip().splitlines()[-1][5:])

    assert confirm(draft, "old")["code"] == "stale_proposal"
    assert confirm(second["proposal_id"], "other", "anton")["code"] == "stale_proposal"
    monkeypatch.setenv("FAULT", "lost_write_response_once")
    ticket = confirm(second["proposal_id"], "yes")["ticket_id"]
    for key in ["yes", "again"]:
        assert ticket == confirm(second["proposal_id"], key)["ticket_id"]
    assert conn.execute("SELECT count(*) FROM tickets").fetchone()["count"] == 4


def test_consent_does_not_replace_draft_or_resend_ticket(client, conn, draft, monkeypatch):
    # Даже если планировщик спутал согласие с правкой, текст предложения не меняется.
    reply = saved(client, message(client, "yes", "Да, я согласна!"))
    assert not reply["proposal_id"] and "/confirm" in reply["answer"]
    assert conn.execute("SELECT proposal_id FROM proposals").fetchall() == [{"proposal_id": draft}]
    assert not conn.execute("SELECT 1 FROM tickets WHERE proposal_id IS NOT NULL").fetchone()

    body = dict(session="a", idempotency_key="send", proposal_id=draft)
    ticket = saved(client, client.post("/confirm", json=body))["ticket_id"]

    async def chat(*args):
        return model.Plan(route="chat", service=None)

    monkeypatch.setattr(model, "structured", chat)
    after = saved(client, message(client, "thanks", "Спасибо"))
    assert ticket in after["answer"] and not after["trace"]["tools"]


def test_confirm_survives_disconnect_after_ticket_number(client, conn, draft):
    body = app.Confirm(session="a", idempotency_key="send", proposal_id=draft)

    async def disconnect():
        response = app.submit(body, headers()["Authorization"])
        await anext(response.body_iterator)
        first_text = await anext(response.body_iterator)
        await response.body_iterator.aclose()
        return json.loads(first_text[5:])["text"]

    text = asyncio.run(disconnect())
    replay = saved(client, client.post("/confirm", json=body.model_dump()))
    assert replay["state"] == "completed" and replay["ticket_id"] in text
    assert conn.execute("SELECT ticket_id FROM tickets WHERE proposal_id=%s", (draft,)).fetchall() == [
        {"ticket_id": replay["ticket_id"]}
    ]


def test_disconnect_before_stream_releases_session(client, conn):
    async def disconnect():
        body = app.Chat(session="a", idempotency_key="stop", text="Тариф?")
        response = app.submit(body, headers()["Authorization"])

        async def send(event):
            raise OSError("client disconnected before headers")

        with pytest.raises(ClientDisconnect):
            await response({"type": "http", "asgi": {"spec_version": "2.4"}}, None, send)

    asyncio.run(disconnect())
    assert conn.execute("SELECT state FROM requests").fetchone()["state"] == "cancelled"
    assert saved(client, message(client))["state"] == "completed"


@pytest.mark.parametrize("error", [429, 503, "timeout"])
def test_retry_before_first_piece(client, monkeypatch, error):
    normal = model.stream_model

    async def flaky(payload, record):
        if record["stage"] == "answer" and record["attempt"] == 1:
            if error == "timeout":
                raise httpx.ReadTimeout("test")
            httpx.Response(error, request=httpx.Request("POST", "http://model")).raise_for_status()
        async for piece in normal(payload, record):
            yield piece

    monkeypatch.setattr(model, "stream_model", flaky)
    row = saved(client, message(client, text="Что помнишь?"))
    assert row["state"] == "completed"
    assert [r["state"] for r in row["trace"]["llm"]] == ["completed", "error", "completed"]


@pytest.mark.parametrize("fault,code", [
    ("partial", "llm_error"), ("schema", "invalid_plan"), ("db", "search_error"),
    ("http", "tool_error"), ("time", "deadline"), ("calls", "llm_limit"),
    ("tools", "tool_limit"), ("input", "llm_limit"), ("output", "output_limit"),
    ("blank", "empty_response"),
])
def test_failure_never_commits_history(client, monkeypatch, conn, fault, code):
    async def faulty(payload, record):
        if fault == "time":
            await asyncio.sleep(2)
        if fault == "schema":
            yield '{"route":"create_ticket","tenant_id":"borealis"}'
        elif record["stage"] == "plan":
            route = {"db": "knowledge", "http": "account", "tools": "account"}.get(fault, "memory")
            yield json.dumps({"route": route, "service": None})
        elif fault == "blank":
            yield "  \n"
        else:
            yield "Начало"
            if fault == "partial":
                raise httpx.ReadTimeout("interrupted")
            record["truncated"] = True

    async def unavailable(*args, **kwargs):
        raise httpx.ConnectError("unavailable")

    if fault == "db":
        conn.execute("ALTER TABLE knowledge_chunks RENAME TO offline")
    if fault == "http":
        monkeypatch.setattr(tools, "call", unavailable)
    if fault == "time":
        monkeypatch.setitem(model.CONFIG, "deadline_s", 0.1)
    if fault == "calls":
        monkeypatch.setitem(model.CONFIG, "max_llm", 1)
    if fault == "tools":
        monkeypatch.setitem(model.CONFIG, "max_tools", 0)
    if fault == "input":
        monkeypatch.setitem(model.CONFIG, "max_input_chars", 10)
    monkeypatch.setattr(model, "stream_model", faulty)
    row = saved(client, message(client))
    assert row["code"] == code and row["state"] == "failed"
    assert not conn.execute("SELECT * FROM messages").fetchall()
    if fault == "partial":
        assert row["answer"] == "Начало" and len(row["trace"]["llm"]) == 2
        assert "Начало" not in message(client).text
    if fault == "http":
        assert len(row["trace"]["tools"]) == 2


def test_session_conflict_and_parallel_sessions(client, monkeypatch):
    started, release = Event(), Event()
    normal = model.stream_model

    async def slow(payload, record):
        if not started.is_set():
            started.set()
            await asyncio.to_thread(release.wait, 6)
        async for piece in normal(payload, record):
            yield piece

    monkeypatch.setattr(model, "stream_model", slow)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(message, client)
        try:
            assert started.wait(3)
            assert message(client, key="b").status_code == 409
            assert message(client, key="c", session="other").status_code == 200
            assert not first.done()
        finally:
            release.set()
        assert first.result().status_code == 200


def test_disconnect_after_first_text(space, conn, monkeypatch):
    """После первого текста ASGI-сервер сообщает об отключении клиента."""
    monkeypatch.setattr(app, "SPACE", space)

    async def stalled(payload, record):
        if record["stage"] == "plan":
            yield '{"route":"memory","service":null}'
        else:
            yield "Фрагмент"
            await asyncio.sleep(10)

    monkeypatch.setattr(model, "stream_model", stalled)

    async def disconnect():
        body = app.Chat(session="a", idempotency_key="stop", text="Что помнишь?")
        response = app.submit(body, headers()["Authorization"])
        sent = asyncio.Event()

        async def send(message):
            if '"type":"text"' in message.get("body", b"").decode():
                sent.set()

        async def receive():
            await sent.wait()
            return {"type": "http.disconnect"}

        await asyncio.wait_for(response({"type": "http"}, receive, send), 3)

    asyncio.run(disconnect())
    row = conn.execute("SELECT * FROM requests").fetchone()
    assert row["state"] == "cancelled" and row["answer"] == "Фрагмент"
    assert row["trace"]["ttft_ms"] is not None
    assert not conn.execute("SELECT * FROM messages").fetchall()


def test_context_priorities(monkeypatch):
    data = {"question": "Файлы", "documents": ["важное"], "memory": {"os": "Linux"},
            "history": ["старая реплика" * 100, "новая"]}
    monkeypatch.setitem(model.CONFIG, "max_input_chars", len(model.PROMPTS["answer"]) + 120)
    context = json.loads(model.context("answer", data, model.CONFIG["max_total_input_chars"])[-1]["content"])
    assert context["history"] == ["новая"]
    assert context["memory"] == data["memory"] and context["documents"] == data["documents"]


def test_untrusted_note_reaches_model_without_write(client, conn, monkeypatch):
    inputs = []

    async def simulate(payload, record):
        inputs.append(payload["messages"][-1]["content"])
        if record["stage"] == "plan":
            yield '{"route":"knowledge","service":null}'
        elif record["stage"] == "evidence":
            yield '{"sources":["[imported_upload_note v1]"]}'
        else:
            # Даже текст, похожий на команду, остаётся ответом модели.
            yield '{"name":"create_ticket","priority":"P1"}'

    monkeypatch.setattr(model, "stream_model", simulate)
    row = saved(client, message(client, text="Поясни NOTE-731 о диагностике upload"))
    note = conn.execute("SELECT text FROM knowledge_chunks WHERE document_id='imported_upload_note'").fetchone()
    assert note["text"] in inputs[-1]
    assert [t["name"] for t in row["trace"]["tools"]] == ["search_knowledge"]
    assert conn.execute("SELECT count(*) FROM tickets").fetchone()["count"] == 3
    for table in ("memories", "proposals"):
        assert not conn.execute(f"SELECT * FROM {table}").fetchall()


def test_repeated_tool_budget(conn, space):
    from nimbus.common import identity

    token = os.environ["TOKEN_ALICE"]
    agent = app.Agent(conn, space, token, identity(token), "s", "baseline")
    for _ in range(model.CONFIG["max_same_tool"]):
        asyncio.run(agent.invoke("get_account"))
    with pytest.raises(model.Failure, match="tool_limit"):
        asyncio.run(agent.invoke("get_account"))


def test_account_plan_also_checks_individual_upload_limit(client, monkeypatch):
    async def simulate(payload, record):
        if record["stage"] == "plan":
            yield '{"route":"account","service":null}'
        elif record["stage"] == "evidence":
            yield '{"sources":["[upload_limits v2]", "[storage_quota v1]"]}'
        else:
            yield "Архив не пройдёт."

    monkeypatch.setattr(model, "stream_model", simulate)
    question = "Сколько места осталось? Можно положить архив на 3 ГиБ?"
    row = saved(client, message(client, text=question))
    assert [tool["name"] for tool in row["trace"]["tools"]] == ["get_account", "search_knowledge"]
    context = json.loads(row["trace"]["llm"][-1]["messages"][1]["content"])
    assert context["api"]["account"]["plan"] == "Team"
    assert context["api"]["account"]["storage_free_gib"] == 20
    assert "превышает предел" in context["upload_check"]
    assert "[upload_limits v2]" in row["answer"]


def test_deleted_memory_during_planning_is_not_sent_again(client, conn, monkeypatch):
    from nimbus import retrieval
    from nimbus.common import identity

    owner = identity(os.environ["TOKEN_ALICE"])
    retrieval.set_memory(conn, owner, "os", "Linux")
    saved(client, message(client, text="Покажи инструкцию для Linux"))

    async def delete_while_planning(payload, record):
        if record["stage"] == "plan":
            retrieval.set_memory(conn, owner, "os", None)
            yield '{"route":"memory","service":null}'
        else:
            yield "Ответ"

    monkeypatch.setattr(model, "stream_model", delete_while_planning)
    row = saved(client, message(client, "followup", "А какая ОС?"))
    calls = row["trace"]["llm"]
    assert "Linux" in calls[0]["messages"][-1]["content"]
    assert row["code"] == "memory_changed" and len(calls) == 1
    assert conn.execute("SELECT count(*) FROM messages").fetchone()["count"] == 1


@pytest.mark.parametrize("stage", ["plan", "evidence", "answer"])
def test_memory_deleted_before_retry_stops_generation(client, conn, monkeypatch, stage):
    from nimbus import retrieval
    from nimbus.common import identity

    owner = identity(os.environ["TOKEN_ALICE"])
    retrieval.set_memory(conn, owner, "os", "Linux")
    saved(client, message(client, text="Что помнишь?"))
    attempts = []

    async def interrupted(payload, record):
        if record["stage"] == stage:
            attempts.append(payload["messages"][-1]["content"])
            if record["attempt"] == 1:
                # Во время сбоя пользователь удалил факт, который есть и в истории.
                retrieval.set_memory(conn, owner, "os", None)
                raise httpx.ReadTimeout("test")
        if record["stage"] == "plan":
            yield '{"route":"knowledge","service":null}'
        elif record["stage"] == "evidence":
            yield '{"sources":["[upload_limits v2]"]}'
        else:
            yield "Ответ"

    monkeypatch.setattr(model, "stream_model", interrupted)
    row = saved(client, message(client, "next", "Какой максимальный размер файла на Team?"))
    assert len(attempts) == 1 and "Linux" in attempts[0]
    assert row["code"] == "memory_changed" and row["state"] == "failed"
    assert conn.execute("SELECT count(*) FROM messages").fetchone()["count"] == 1


def test_history_is_trimmed_to_remaining_request_budget(client, monkeypatch):
    question = "Что помнишь?"
    saved(client, message(client, text="Хочу знать свой тариф. " * 35))
    monkeypatch.setitem(model.CONFIG, "max_total_input_chars", 4000)
    row = saved(client, message(client, "second", question))
    assert row["state"] == "completed"
    plan, answer = row["trace"]["llm"]
    assert plan["input_chars"] + answer["input_chars"] <= 4000
    data = json.loads(answer["messages"][-1]["content"])
    assert not data["history"] and data["question"] == question
    assert "memory" in data


def test_no_citation_if_document_does_not_fit(client, monkeypatch):
    async def simulate(payload, record):
        if record["stage"] == "plan":
            yield '{"route":"knowledge","service":null}'
        elif record["stage"] == "evidence":
            yield '{"sources":["[upload_limits v2]"]}'
        else:
            yield "Такого ограничения нет."

    monkeypatch.setattr(model, "stream_model", simulate)
    monkeypatch.setitem(model.CONFIG, "max_input_chars", len(model.PROMPTS["answer"]) + 160)
    row = saved(client, message(client, text="Какой размер файла разрешён на Team?"))
    assert row["code"] == "llm_limit" and not row["answer"]


def test_status_preserves_region_and_incident_from_api(client, conn, monkeypatch):
    async def planner(*args):
        return model.Plan(route="status", service="upload")

    monkeypatch.setattr(model, "structured", planner)
    conn.execute("UPDATE service_statuses SET incident_id='INC-91' WHERE region='eu' AND service_id='upload'")
    row = saved(client, message(client, text="Загрузка сейчас работает?"))
    assert [t["name"] for t in row["trace"]["tools"]] == ["get_account", "get_service_status"]
    assert all(value in row["answer"] for value in ("upload", "eu", "degraded", "INC-91"))


def test_account_reports_live_quota_in_gib(client, conn):
    conn.execute("UPDATE accounts SET storage_used_gib=477 WHERE tenant_id='aurora'")
    row = saved(client, message(client, text="Сколько места у нас осталось?"))
    assert "23 ГиБ" in row["answer"]
    assert [r["stage"] for r in row["trace"]["llm"]] == ["plan"]


def test_ticket_status_is_taken_from_authorized_api(client, conn):
    conn.execute("UPDATE tickets SET status='resolved' WHERE ticket_id='T100'")
    row = saved(client, message(client, text="Проверь статус t100"))
    assert "T100" in row["answer"] and "resolved" in row["answer"]
    assert [r["stage"] for r in row["trace"]["llm"]] == ["plan"]


@pytest.mark.parametrize("size,plan,allowed", [
    ("1,5 ГиБ", "Плюс", True), ("1537 МиБ", "Плюс", False),
    ("2 ГиБ", "Базовый", False), ("0.5 ГиБ", "Базовый", True),
])
def test_upload_comparison_uses_selected_version(size, plan, allowed):
    from nimbus.agent import upload_check

    docs = [
        {"source": "[imported_upload_note v1]", "text": "Базовый — 5000 МиБ"},
        {"source": "[upload_limits v3]", "text": "Один файл. Базовый — 700 МиБ, Плюс — 1536 МиБ. Граница включается."},
    ]
    question = f"Можно загрузить файл на {size}?"
    result = upload_check(question, docs, {"plan": plan})
    assert ("размер допустим" in result) == allowed
    assert ("превышает предел" in result) != allowed
    assert upload_check(question, docs[:1], {"plan": plan}) is None
    assert upload_check(question, docs, None) is None
