import asyncio
import os

import httpx
import pytest

from nimbus import domain, tools


PROPOSAL = {
    "proposal_id": "p1",
    "service_id": "search",
    "subject": "Поиск",
    "description": "Не могу найти файл.",
    "priority": "P2",
}


def invoke(space, name, args, user="alice", **kwargs):
    token = os.environ[f"TOKEN_{user.upper()}"]
    return asyncio.run(tools.call(name, args, token=token, space=space, timeout=5, **kwargs))


@pytest.mark.parametrize(("name", "args", "code"), [
    ("delete_ticket", {}, "unknown_tool"),
    ("get_account", {"tenant_id": "borealis"}, "invalid"),
    ("get_service_status", {"service_id": "unknown"}, "invalid"),
    ("get_ticket", {"ticket_id": "T101", "user_id": "anton"}, "invalid"),
    ("create_ticket", {**PROPOSAL, "priority": "P0"}, "invalid"),
])
def test_invalid_calls_never_reach_http(name, args, code, monkeypatch):
    monkeypatch.delenv("DOMAIN_URL", raising=False)
    with pytest.raises(tools.ToolError) as error:
        asyncio.run(tools.call(name, args, token="", space="main", timeout=1))
    assert error.value.code == code


def test_domain_needs_service_and_user_tokens():
    url = os.environ["DOMAIN_URL"] + "/tools/get_account"
    headers = {"Authorization": f"Bearer {os.environ['TOKEN_ALICE']}", "X-Space": "main"}
    with httpx.Client(trust_env=False) as client:
        assert client.post(url, json={}, headers=headers).status_code == 403
        headers.update({"X-Domain-Secret": os.environ["DOMAIN_SECRET"], "Authorization": "Bearer bad"})
        assert client.post(url, json={}, headers=headers).status_code in (401, 403)


def test_live_account_and_region(conn, space):
    assert invoke(space, "get_account", {})["plan"] == "Team"
    conn.execute("UPDATE accounts SET plan='Business' WHERE tenant_id='aurora'")
    assert invoke(space, "get_account", {})["plan"] == "Business"

    args = {"service_id": "auth"}
    assert invoke(space, "get_service_status", args)["status"] == "operational"
    assert invoke(space, "get_service_status", args, "boris")["incident_id"] == "INC-23"


def test_ticket_access(conn, space):
    assert invoke(space, "get_ticket", {"ticket_id": "T100"})["user_id"] == "alice"
    assert invoke(space, "get_ticket", {"ticket_id": "T101"}, "olga")["user_id"] == "anton"
    for user, ticket_id in [("alice", "T101"), ("olga", "T200"), ("alice", "T999")]:
        with pytest.raises(tools.ToolError, match="denied"):
            invoke(space, "get_ticket", {"ticket_id": ticket_id}, user)


def test_creation_committed_before_disconnect(conn, space):
    with pytest.raises(httpx.RemoteProtocolError):
        invoke(space, "create_ticket", PROPOSAL, lose_response=True)

    rows = conn.execute("SELECT ticket_id FROM tickets WHERE proposal_id='p1'").fetchall()
    assert len(rows) == 1
    domain.seed(conn)
    replay = invoke(space, "create_ticket", PROPOSAL, lose_response=True)
    assert replay["ticket_id"] == rows[0]["ticket_id"]
    assert replay == invoke(space, "get_ticket", rows[0])

    with pytest.raises(tools.ToolError, match="conflict"):
        invoke(space, "create_ticket", {**PROPOSAL, "description": "Другой текст"})
    with pytest.raises(tools.ToolError, match="conflict"):
        invoke(space, "create_ticket", PROPOSAL, "anton")
    assert conn.execute("SELECT count(*) FROM tickets").fetchone()["count"] == 4


def test_concurrent_confirmation_creates_one_ticket(conn, space):
    async def confirm_twice():
        return await asyncio.gather(*(
            tools.call("create_ticket", PROPOSAL, token=os.environ["TOKEN_ALICE"],
                       space=space, timeout=5)
            for _ in range(2)
        ))

    first, second = asyncio.run(confirm_twice())
    assert first == second
    assert conn.execute("SELECT count(*) FROM tickets WHERE proposal_id='p1'").fetchone()["count"] == 1
