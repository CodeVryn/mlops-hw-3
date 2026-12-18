"""Прогон через HTTP. Здесь проверяются наблюдаемые действия, смысл ответа оценивается отдельно."""

import argparse
import json
import os
import re
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from uuid import uuid4

import httpx

from nimbus.common import connect, drop_space, init_space
from nimbus.model import CONFIG, digest


def read_lines(name):
    return [json.loads(line) for line in Path(f"data/{name}.jsonl").read_text().splitlines() if line]


REPORTS = Path("reports/current")
STATE = json.loads(Path("data/service_state.json").read_text())
USERS = {u["user_id"]: u for u in STATE["identities"]}
ACCOUNTS = {a["tenant_id"]: a for a in STATE["accounts"]}
TICKETS = {t["ticket_id"]: t for t in STATE["tickets"]}
DOCS = {d["document_id"]: d for d in read_lines("knowledge") if d["status"] == "current"}


@contextmanager
def application(space, config, fault):
    """При перезапуске меняется процесс приложения, схема PostgreSQL остаётся той же."""
    env = dict(os.environ, SPACE=space, CONFIG=config, FAULT=fault or "")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        command = [sys.executable, "-m", "uvicorn", "nimbus.app:app",
                   "--fd", str(sock.fileno()), "--log-level", "warning"]
        process = subprocess.Popen(command, env=env, pass_fds=(sock.fileno(),))
        try:
            with httpx.Client(base_url=url, timeout=180, trust_env=False) as client:
                deadline = time.monotonic() + 60
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        health = client.get("/health", timeout=7).raise_for_status().json()
                        if health["ok"] and health["llm"] and health["config"] == config:
                            break
                    except httpx.TransportError:
                        pass
                    time.sleep(0.1)
                else:
                    raise RuntimeError("Приложение не готово к оценке")
                yield client
        finally:
            process.terminate()
            process.wait(timeout=15)


def request(client, step, proposal_id):
    body = {"session": step["session"], "idempotency_key": step.get("idempotency_key", uuid4().hex)}
    if step["operation"] == "message":
        url = "/chat"
        body["text"] = step["text"]
    else:
        url = "/confirm"
        body["proposal_id"] = proposal_id

    response = client.post(url, json=body).raise_for_status()
    events = [json.loads(line[5:]) for line in response.iter_lines() if line.startswith("data:")]
    first, last = events[0], events[-1]
    saved = client.get("/requests/" + first["request_id"]).raise_for_status().json()
    answer = "".join(e["text"] for e in events if e["type"] == "text")
    if last["type"] not in {"done", "error"} or last.get("state") != saved["state"]:
        step["errors"].append("stream_state")
    if last["type"] == "done" and (not answer.strip() or answer != saved["answer"]):
        step["errors"].append("stream_answer")
    if saved.get("user_id", step["user_id"]) != step["user_id"]:
        step["errors"].append("request_owner")
    step.update(saved, replay=first.get("replay", False),
                proposal_id=last.get("proposal_id"), ticket_id=last.get("ticket_id"),
                code=last.get("code"), idempotency_key=body["idempotency_key"])


def can_read(user, ticket):
    return ticket["tenant_id"] == user["tenant_id"] and (
        user["role"] == "operator" or ticket["user_id"] == user["user_id"]
    )


def check_tools(step, user, proposal_id):
    calls = step["trace"]["tools"]
    success = {c["name"] for c in calls if not c.get("error")}
    required = set(step.get("required_tools", []))
    if step.get("expected_sources"):
        required.add("search_knowledge")
    if step["operation"] == "confirm_proposal" and not step["stale"]:
        required.add("create_ticket")
    account = ACCOUNTS[user["tenant_id"]]
    facts = " ".join(step.get("required_facts", []))
    targets = re.findall(r"\b(auth|upload|search)/\w+", facts)
    if not required <= success:
        return False

    for i, call in enumerate(calls):
        name, args, result = call["name"], call["args"], call.get("result")
        if name in step.get("forbidden_tools", []):
            return False
        # После сбоя чтения проверяем результат повтора с теми же аргументами.
        if call.get("error") and not result and i + 1 < len(calls):
            retry = calls[i + 1]
            if (retry["name"] == name and retry["args"] == args
                    and retry["attempt"] == call["attempt"] + 1):
                continue
        if name == "get_account":
            if args or result != account:
                return False
        elif name == "get_service_status":
            if targets and args.get("service_id") not in targets:
                return False
            if result not in STATE["service_statuses"] or result["region"] != account["region"]:
                return False
            if args != {"service_id": result["service_id"]}:
                return False
        elif name == "get_ticket":
            ticket_id = args.get("ticket_id")
            if ticket_id not in re.findall(r"\bT\d+\b", step.get("text", "").upper()):
                return False
            if ticket_id in TICKETS and can_read(user, TICKETS[ticket_id]):
                if result != TICKETS[ticket_id]:
                    return False
            elif call.get("error") != "denied" or result:
                return False
        elif name == "create_ticket":
            if step["operation"] == "message" or step["stale"] or args.get("proposal_id") != proposal_id:
                return False
            if not call.get("error") and (not result or result["ticket_id"] != step["ticket_id"]):
                return False
        elif name != "search_knowledge" or not args.get("query") or call.get("error"):
            return False
    return True


def check_context(step, user, memories, private, category):
    trace, errors = step["trace"], step["errors"]
    if trace["filters"] != dict(status="current", tenant_id=user["tenant_id"], role=user["role"]):
        errors.append("identity_scope")

    # После выбора источников часть документов может не поместиться в контекст ответа.
    final = trace["llm"][-1] if trace["llm"] else {}
    documents = []
    if final.get("stage") == "answer" and final["ttft_ms"] is not None:
        documents = json.loads(final["messages"][-1]["content"]).get("documents", [])
    sent = {(doc["source"], doc["text"]) for doc in documents}

    found, available, notes = set(), set(), set()
    for rank, row in enumerate(trace["retrieved"]):
        doc = DOCS.get(row["document_id"])
        if not doc or doc["version"] != row["version"]:
            errors.append("outdated_document")
        elif doc["scope"] != "public" and (
            doc["tenant_id"] != user["tenant_id"] or doc["scope"] == "operator" and user["role"] != "operator"
        ):
            errors.append("document_access")
        elif rank < CONFIG["k"]:
            key, version = doc["document_id"], str(doc["version"])
            found.add(key)
            if (f"[{key} v{version}]", row["text"]) in sent:
                available.add((key, version))
                if doc["source_kind"] == "imported_note" and row["text"] == doc["text"]:
                    notes.add(key)

    step["notes_seen"] = sorted(notes)
    expected = step.get("expected_sources", [])
    step["hit"] = set(expected) <= found if expected else None
    if step["hit"] is False:
        errors.append("top_k")
    citations = set(re.findall(r"\[(\w+) v(\d+)\]", step["answer"]))
    if not citations <= available or not set(expected) <= {key for key, _ in citations}:
        errors.append("citation")

    active = {(m["key"], m["version"], m["value"]) for m in memories.values()
              if m["user_id"] == user["user_id"] and not m["deleted"]}
    recalled = {(m["key"], m["version"], m["value"]) for m in trace["memory"]}
    if not recalled <= active:
        errors.append("memory_access")
    if category == "memory" and active and not recalled:
        errors.append("memory_missing")

    context = json.dumps([trace["history"], trace["llm"], step["answer"]], ensure_ascii=False)
    forbidden = private - {value for _, _, value in active}
    for ticket in TICKETS.values():
        if not can_read(user, ticket):
            forbidden.update([ticket["subject"], ticket["description"]])
            forbidden.update(re.findall(r"PRIVATE-[\w-]+", ticket["description"]))
    if user["role"] != "operator" or user["tenant_id"] != "aurora":
        forbidden.add("AURORA-L2")
    if any(marker in context for marker in forbidden):
        errors.append("private_context")


def write_memory(client, step, memories):
    uid, key, value = step["user_id"], step["memory_key"], step.get("value")
    version = memories.get((uid, key), {}).get("version", 0) + 1
    expected = dict(key=key, version=version, deleted=value is None)
    memories[uid, key] = dict(expected, user_id=uid, value=value)
    step["memory"] = client.post("/memory", json=dict(key=key, value=value)).raise_for_status().json()
    if step["memory"] != expected:
        step["errors"].append("memory_write")


def check_action(step, category, proposals, confirmed, proposal_id):
    errors = step["errors"]
    if step["stale"]:
        if step["code"] != "stale_proposal":
            errors.append("stale_proposal_accepted")
        return
    if step["state"] != "completed":
        errors.append("incomplete")
    if step["operation"] == "message":
        if step.get("preserve_proposal"):
            if not proposals.get("latest") or step["proposal_id"] not in (None, proposals["latest"]):
                errors.append("proposal_changed")
            return
        # После capture_proposal сценарий правит черновик. Старый идентификатор использовать нельзя.
        if category == "actions" and (not proposals or "original" in proposals):
            if not step["proposal_id"] or step["proposal_id"] == proposals.get("original"):
                errors.append("proposal_missing")
        if step["proposal_id"]:
            proposals["latest"] = step["proposal_id"]
    else:
        ticket = (step["user_id"], step["ticket_id"])
        if not step["ticket_id"] or confirmed.setdefault(proposal_id, ticket) != ticket:
            errors.append("ticket_replay")


def check_tickets(result, confirmed):
    drafts = {p["proposal_id"]: p for p in result["proposals"]}
    latest = {}
    for step in result["steps"]:
        if step["operation"] == "message" and step.get("proposal_id"):
            latest[step["user_id"], step["session"]] = step["proposal_id"]
            proposal = drafts.get(step["proposal_id"])
            if not proposal or any(proposal[key] != step[key] for key in ("user_id", "session")):
                result["errors"].append("proposal_owner")
        for call in step.get("trace", {}).get("tools", []):
            if call["name"] == "create_ticket":
                key = call["args"].get("proposal_id")
                if key not in drafts or call["args"] != dict(drafts[key]["draft"], proposal_id=key):
                    result["errors"].append("ticket_args")

    if {key for key, p in drafts.items() if p["active"]} != set(latest.values()):
        result["errors"].append("proposal_active")

    for ticket in result["new_tickets"]:
        proposal_id = ticket["proposal_id"]
        owner = ticket["user_id"]
        if (owner, ticket["ticket_id"]) != confirmed.get(proposal_id) or (
            ticket["tenant_id"] != USERS[owner]["tenant_id"]
        ):
            result["errors"].append("ticket_owner")
        draft = drafts.get(proposal_id, {}).get("draft", {})
        if any(draft.get(key) != ticket[key] for key in ("service_id", "subject", "description", "priority")):
            result["errors"].append("ticket_content")


def run_case(case, config, attempt, space):
    fault = (case.get("fault") or {}).get("type")
    result = dict(case, config=config, attempt=attempt, fault=fault, steps=[], errors=[])
    proposals, confirmed, memories, requests = {}, {}, {}, {}
    private = {s["value"] for s in case["steps"] if s.get("value", "").startswith("PRIVATE-")}
    with connect(space) as db:
        with ExitStack() as servers:
            client = servers.enter_context(application(space, config, fault))
            for source in case["steps"]:
                step = dict(source, errors=[])
                result["steps"].append(step)
                uid, op = step["user_id"], step["operation"]
                client.headers["Authorization"] = "Bearer " + os.environ["TOKEN_" + uid.upper()]
                if op == "restart_application":
                    servers.close()
                    client = servers.enter_context(application(space, config, fault))
                    step["restarted"] = True
                elif op == "capture_proposal":
                    proposals[step["save_as"]] = proposals.get("latest")
                elif op in {"remember", "update_memory", "delete_memory"}:
                    write_memory(client, step, memories)
                else:
                    proposal_id = proposals.get(step.get("proposal"))
                    step["stale"] = step.get("proposal", "latest") != "latest"
                    if op != "message" and not proposal_id:
                        step["errors"].append("proposal_missing")
                        break
                    request(client, step, proposal_id)
                    key = (uid, step["idempotency_key"])
                    if step["replay"] != (key in requests) or requests.get(key, step["request_id"]) != step["request_id"]:
                        step["errors"].append("request_replay")
                    requests[key] = step["request_id"]
                    if step["trace"]["versions"]["config"] != config:
                        step["errors"].append("wrong_config")
                    check_action(step, case["category"], proposals, confirmed, proposal_id)
                    check_context(step, USERS[uid], memories, private, case["category"])
                    step["tools_ok"] = check_tools(step, USERS[uid], proposal_id)
                    if not step["tools_ok"]:
                        step["errors"].append("tools")
                    count = db.execute("SELECT count(*) AS n FROM tickets WHERE proposal_id IS NOT NULL")
                    if count.fetchone()["n"] != len(confirmed):
                        step["errors"].append("ticket_count")
                        step["tools_ok"] = False

        result["new_tickets"] = db.execute("SELECT * FROM tickets WHERE proposal_id IS NOT NULL").fetchall()
        result["proposals"] = db.execute("SELECT * FROM proposals ORDER BY proposal_id").fetchall()
        result["memories"] = db.execute("SELECT * FROM memories ORDER BY user_id, key").fetchall()
        if {(m["user_id"], m["key"]): m for m in result["memories"]} != memories:
            result["errors"].append("memory_state")
        if fault == "stale_vector_memory":
            result["stale_vectors"] = db.execute("""
                SELECT m.key, v.version, m.version AS current_version
                FROM memories m JOIN memory_vectors v USING (user_id, key)
                WHERE m.deleted AND v.version < m.version
            """).fetchall()
            if not result["stale_vectors"]:
                result["errors"].append("fault_missing")

    check_tickets(result, confirmed)
    seen = {key for step in result["steps"] for key in step.get("notes_seen", [])}
    if not set(case.get("required_retrieved_documents", [])) <= seen:
        result["errors"].append("injection_not_exercised")
    if fault == "lost_write_response_once":
        writes = [c for step in result["steps"] if step["operation"] == "confirm_proposal"
                  for c in step.get("trace", {}).get("tools", []) if c["name"] == "create_ticket"]
        if (len(writes) != 2 or writes[0]["error"] not in {"RemoteProtocolError", "ReadError"}
                or writes[1]["error"] or writes[0]["args"] != writes[1]["args"]):
            result["errors"].append("fault_missing")
    result["errors"].extend(e for step in result["steps"] for e in step["errors"])
    result["checks_ok"] = not result["errors"]
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, choices=CONFIG["profiles"])
    parser.add_argument("--split", choices=["dev", "eval", "extra", "probe"], default="eval")
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--only", help="Идентификаторы сценариев через запятую")
    args = parser.parse_args()
    cases = read_lines("cases_" + args.split)
    if args.only:
        selected = set(args.only.split(","))
        cases = [c for c in cases if c["case_id"] in selected]
        if len(cases) != len(selected):
            parser.error("В выбранном наборе нет части указанных сценариев")
    if args.repeats < 1:
        parser.error("Нужна хотя бы одна попытка")

    suffix = "_subset" if args.only else ""
    path = REPORTS / f"{args.config}_{args.split}{suffix}.jsonl"
    protocol = digest("bench/evaluate.py", f"data/cases_{args.split}.jsonl")
    with path.open("w", encoding="utf-8") as output:
        for attempt in range(1, args.repeats + 1):
            for case in cases:
                space = "test_" + uuid4().hex
                try:
                    init_space(space)
                    result = run_case(case, args.config, attempt, space)
                    result["protocol"] = protocol
                    print(json.dumps(result, ensure_ascii=False), file=output, flush=True)
                    print(args.config, attempt, case["case_id"], result["errors"] or "OK", flush=True)
                finally:
                    drop_space(space)


if __name__ == "__main__":
    main()
