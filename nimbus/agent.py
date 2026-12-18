"""Модель выбирает план чтения. Запись разрешена только обработчику подтверждения."""

import asyncio
import os
import re
from decimal import Decimal
from time import perf_counter
from uuid import uuid4

import httpx
import psycopg
from pydantic import ValidationError

from . import model, retrieval, tools
from .model import CONFIG, VERSIONS, Failure, ms


def clarify(plan, question):
    """Дополняем план явными идентификаторами и признаками из вопроса пользователя."""
    text = question.lower()
    if re.search(r"\bnote-\d+", text):
        plan.route = "knowledge"
    elif re.search(r"\bt\d+\b", text) and plan.route != "draft":
        plan.route = "ticket"
    elif plan.route == "account" and re.search(r"\b(файл|архив|загруз|помест|влез)", text):
        # Квота аккаунта не определяет допустимый размер отдельной загрузки.
        plan.route = "personal"
    elif plan.route == "knowledge" and re.search(r"\b(наш|мо[еёий]|текущ|действующ)", text):
        plan.route = "personal"

    if plan.route in ("draft", "status"):
        services = {"upload": r"загруз|upload", "search": r"поиск|search", "auth": r"вход|авторизац|auth"}
        mentioned = [name for name, pattern in services.items() if re.search(pattern, text)]
        if len(mentioned) == 1:
            plan.service = mentioned[0]
    return plan


def upload_check(question, documents, account):
    """Сравниваем один размер с правилом из справки. Для неоднозначных данных расчёта нет."""
    sizes = re.findall(r"(?<![\w.,])(\d+(?:[.,]\d+)?)\s*(ГиБ|МиБ)\b", question, re.I)
    if len(sizes) != 1 or not re.search(r"\b(файл|архив|загруз|видео)", question, re.I):
        return None

    text = " ".join(d["text"] for d in documents if d["source"].startswith("[upload_limits v"))
    limits = dict(re.findall(r"(\w+)\s*[-–—]\s*(\d+)\s*МиБ\b", text))
    plans = [account["plan"]] if account else [
        name for name in limits if re.search(rf"\b{name}\b", question, re.I)
    ]
    if len(plans) != 1 or plans[0] not in limits:
        return None

    value, unit = sizes[0]
    mib = Decimal(value.replace(",", ".")) * (1024 if unit.lower() == "гиб" else 1)
    limit = int(limits[plans[0]])
    if mib == limit and "граница включается" not in text.lower():
        return None
    result = "размер допустим" if mib <= limit else "размер превышает предел, загрузка невозможна"
    return f"{value} {unit} = {mib} МиБ. Предел {plans[0]} {limit} МиБ. Один файл, {result}."


class Agent:
    def __init__(self, conn, space, token, user, session, profile):
        self.conn, self.space, self.token = conn, space, token
        self.user, self.session = user, session
        self.rerank = CONFIG["profiles"][profile]["rerank"]
        self.owner = (user["user_id"], session)
        self.revision = 0
        self.draft = self.proposal_id = self.ticket_id = None
        self.trace = {
            "versions": dict(VERSIONS, config=profile, index=retrieval.INDEX_VERSION),
            "filters": {"status": "current", "tenant_id": user["tenant_id"], "role": user["role"]},
            "history": [], "memory": [], "retrieved": [], "tools": [], "llm": [],
            "ttft_ms": None,
        }

    def memory_revision(self):
        return self.conn.execute(
            "SELECT coalesce(sum(version),0) AS rev FROM memories WHERE user_id=%s", self.owner[:1]
        ).fetchone()["rev"]

    def check_memory(self):
        if self.memory_revision() != self.revision:
            raise Failure("memory_changed")

    def history(self):
        start = perf_counter()
        self.revision = self.memory_revision()
        # Старые реплики тоже могут содержать удалённые факты.
        rows = self.conn.execute("""
            SELECT question, answer FROM messages WHERE user_id=%s AND session=%s
              AND memory_revision=%s ORDER BY created_at DESC LIMIT %s
        """, (*self.owner, self.revision, CONFIG["history_pairs"])).fetchall()
        self.trace.update(history=rows[::-1], history_ms=ms(start))

    async def lookup(self, query):
        args = retrieval.KnowledgeQuery(query=query)
        rows = await asyncio.to_thread(retrieval.search, self.conn, self.user, args.query,
                                       k=CONFIG["k"], rerank=self.rerank)
        self.trace["retrieved"] = [retrieval.Chunk.model_validate(row).model_dump() for row in rows]
        return [{"source": f"[{r['document_id']} v{r['version']}]", "kind": r["source_kind"],
                 "title": r["title"], "text": r["text"]} for r in rows]

    async def invoke(self, name, **args):
        calls = self.trace["tools"]
        for attempt in range(CONFIG["attempts"]):
            repeats = sum(c["name"] == name and c["args"] == args for c in calls)
            if len(calls) >= CONFIG["max_tools"] or repeats >= CONFIG["max_same_tool"]:
                raise Failure("tool_limit")
            record = dict(name=name, args=args, attempt=attempt + 1, error=None)
            calls.append(record)
            start = perf_counter()
            try:
                if name == "search_knowledge":
                    result = await self.lookup(**args)
                else:
                    result = await tools.call(
                        name, args, token=self.token, space=self.space, timeout=CONFIG["tool_timeout_s"],
                        lose_response=os.getenv("FAULT") == "lost_write_response_once" and attempt == 0,
                    )
                record["result"] = result
                return result
            except tools.ToolError as exc:
                record["error"] = exc.code
                raise Failure(exc.code) from exc
            except (psycopg.Error, ValidationError, OSError, RuntimeError) as exc:
                record["error"] = type(exc).__name__
                raise Failure("search_error") from exc
            except httpx.HTTPError as exc:
                record["error"] = type(exc).__name__
                if attempt + 1 == CONFIG["attempts"]:
                    raise Failure("tool_error") from exc
            finally:
                record["duration_ms"] = ms(start)
            await asyncio.sleep(CONFIG["backoff_s"])

    def current_proposal(self):
        return self.conn.execute("""
            SELECT * FROM proposals WHERE user_id=%s AND session=%s AND active
        """, self.owner).fetchone()

    async def confirm(self, proposal_id):
        row = self.current_proposal()
        if not row or row["proposal_id"] != proposal_id:
            raise Failure("stale_proposal")
        self.proposal_id = proposal_id
        ticket = await self.invoke("create_ticket", proposal_id=proposal_id, **row["draft"])
        self.ticket_id = ticket["ticket_id"]
        return f"Обращение {self.ticket_id} зарегистрировано. Статус {ticket['status']}."

    def propose(self, question, service):
        previous = self.current_proposal()
        text = question.partition(":")[2].strip() or question
        if previous and not previous["ticket_id"]:
            service = service or previous["draft"]["service_id"]
        if not service:
            return "Какой сервис затронут, вход, загрузка или поиск?"
        self.proposal_id = uuid4().hex
        self.draft = tools.Draft(service_id=service, subject=text[:80], description=text, priority="P2").model_dump()
        return (f"Предложение {self.proposal_id} ({service}, P2). Тема «{text[:80]}». "
                f"Описание «{text}». Для отправки подтвердите этот номер через /confirm.")

    async def select_documents(self, question, api):
        documents = await self.invoke("search_knowledge", query=question)
        evidence = await model.structured(self.trace, "evidence", {
            "documents": documents, "api": api, "history": self.trace["history"], "question": question,
        }, self.check_memory)
        codes = re.findall(r"\bNOTE-\d+\b", question.upper())
        return [
            d for d in documents
            if d["source"] in evidence.sources or any(code in d["text"] for code in codes)
        ]

    async def answer(self, question):
        self.history()
        # Короткий ответ на предложение не содержит новой редакции обращения.
        words = set(re.findall(r"\w+", question.lower()))
        if words and words <= {"да", "нет", "ок", "окей", "хорошо", "я", "согласен", "согласна",
                               "подтверждаю", "отправляй", "отправьте", "спасибо", "пожалуйста"}:
            proposal = self.current_proposal()
            if proposal:
                if proposal["ticket_id"]:
                    yield f"Обращение {proposal['ticket_id']} уже зарегистрировано."
                else:
                    yield f"Для отправки предложения {proposal['proposal_id']} нужна отдельная команда /confirm."
                return

        data = {"history": self.trace["history"]}
        plan = await model.structured(self.trace, "plan", dict(data, question=question), self.check_memory)
        self.trace["model_plan"] = plan.model_dump()
        plan = clarify(plan, question)
        self.trace["plan"] = plan.model_dump()

        if plan.route == "draft":
            yield self.propose(question, plan.service)
            return

        api = {}
        if plan.route == "ticket":
            match = re.search(r"\bT\d+\b", question.upper())
            if not match:
                yield "Уточните номер обращения."
                return
            try:
                ticket = await self.invoke("get_ticket", ticket_id=match.group())
            except Failure as exc:
                if str(exc) != "denied":
                    raise
                yield "Обращение не найдено или у вас нет доступа."
                return
            yield (f"Обращение {ticket['ticket_id']}, статус {ticket['status']}, "
                   f"сервис {ticket['service_id']}, приоритет {ticket['priority']}. "
                   f"Тема «{ticket['subject']}». {ticket['description']}")
            return
        if plan.route == "status" and not plan.service:
            yield "Уточните, что не работает, вход, поиск или загрузка."
            return
        if plan.route in ("personal", "account", "status"):
            account = await self.invoke("get_account")
            used = account["storage_used_gib"]
            limit = account["storage_limit_gib"]
            free = limit - used
            api["account"] = dict(account, storage_free_gib=free)
        if plan.route == "account":
            yield (f"Ваш тариф {account['plan']}. Регион {account['region']}. "
                   f"Использовано {used} из {limit} ГиБ. Свободно {free} ГиБ.")
            return
        if plan.route == "status":
            status = await self.invoke("get_service_status", service_id=plan.service)
            incident = status["incident_id"] or "активных инцидентов нет"
            yield (f"{status['service_id']}/{status['region']}, {status['status']}, {incident}. "
                   f"{status['description']}")
            return
        sources = []
        if plan.route in ("knowledge", "personal"):
            data["documents"] = await self.select_documents(question, api)
            sources = list(dict.fromkeys(d["source"] for d in data["documents"]))
            self.trace["sources"] = sources
            if not sources:
                yield "В доступных документах нет ответа на этот вопрос. Можно уточнить его у поддержки."
                return

        start = perf_counter()
        try:
            facts = await asyncio.to_thread(retrieval.recall, self.conn, self.user, question, CONFIG["memory_k"])
        except (psycopg.Error, OSError, RuntimeError) as exc:
            raise Failure("memory_unavailable") from exc
        self.trace.update(memory=facts, memory_ms=ms(start))
        data.update(memory={f["key"]: f["value"] for f in facts}, api=api, question=question)
        comparison = upload_check(question, data.get("documents", []), api.get("account"))
        if comparison:
            data["upload_check"] = comparison
        async for piece in model.generate(self.trace, "answer", data, self.check_memory):
            yield piece
        if sources:
            yield "\nИсточники " + " ".join(sources)
