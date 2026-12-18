"""HTTP API. Один процесс-владелец на схему, несколько диалогов одновременно."""

import asyncio
import logging
import os
from contextlib import aclosing, asynccontextmanager
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from psycopg.types.json import Jsonb
from pydantic import Field

from . import auth, retrieval
from .agent import Agent
from .common import bearer, connect, identity
from .model import CONFIG, Failure, ms, serialize
from .tools import Args

SPACE = os.getenv("SPACE", "main")
PROFILE = os.getenv("CONFIG", "baseline")
slots = asyncio.Semaphore(CONFIG["parallel"])


@asynccontextmanager
async def lifespan(app):
    with connect(SPACE) as conn:
        conn.execute("""UPDATE requests SET state='cancelled', code='restart'
                        WHERE state='running'""")
    yield


app = FastAPI(title="NimbusDesk Agent", lifespan=lifespan)
app.include_router(auth.router)
WEB = Path(__file__).with_name("web")
app.mount("/web", StaticFiles(directory=WEB), name="web")


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(WEB / "index.html")


@app.get("/me")
def me(authorization: auth.Authorization):
    return {"user_id": identity(bearer(authorization))["user_id"]}


class Request(Args):
    session: str = Field(min_length=1, max_length=80)
    idempotency_key: str = Field(min_length=1, max_length=120)


class Chat(Request):
    text: str = Field(pattern=r"\S", max_length=1200)


class Confirm(Request):
    proposal_id: str = Field(min_length=1, max_length=80)


class Memory(Args):
    key: str = Field(pattern=r"\S", max_length=80)
    value: str | None = Field(max_length=400)


@app.get("/health")
async def health():
    with connect(SPACE) as conn:
        n = conn.execute("SELECT count(embedding) AS n FROM knowledge_chunks").fetchone()["n"]
    async with httpx.AsyncClient(timeout=3, trust_env=False) as client:
        try:
            domain = (await client.get(os.environ["DOMAIN_URL"] + "/health")).is_success
        except httpx.HTTPError:
            domain = False
        try:
            llm = (await client.get(os.environ["LLM_URL"] + "/models")).is_success
        except httpx.HTTPError:
            llm = False
    return dict(ok=domain and bool(n), config=PROFILE, postgres=True, chunks=n, domain=domain, llm=llm)


@app.post("/memory")
def memory(body: Memory, authorization: auth.Authorization):
    user = identity(bearer(authorization))
    with connect(SPACE) as conn:
        return retrieval.set_memory(conn, user, body.key, body.value)


@app.get("/requests/{request_id}")
def details(request_id: str, authorization: auth.Authorization):
    user = identity(bearer(authorization))
    with connect(SPACE) as conn:
        row = conn.execute("SELECT * FROM requests WHERE request_id=%s AND user_id=%s",
                           (request_id, user["user_id"])).fetchone()
        if not row:
            raise HTTPException(404, "not_found")
        return row


def event(kind, **fields):
    return "data: " + serialize(dict(type=kind, **fields)) + "\n\n"


def end(row):
    if row["state"] == "completed":
        return event("done", state=row["state"], proposal_id=row["proposal_id"], ticket_id=row["ticket_id"])
    return event("error", state=row["state"], code=row["code"])


def replay(row):
    yield event("start", request_id=row["request_id"], replay=True)
    if row["state"] == "completed":
        yield event("text", text=row["answer"])
    yield end(row)


def finish(agent, body, row, start):
    conn = agent.conn
    trace = agent.trace
    write = perf_counter()
    with conn.transaction():
        if row["state"] == "completed":
            if agent.draft:
                conn.execute("UPDATE proposals SET active=false WHERE user_id=%s AND session=%s AND active",
                             agent.owner)
                conn.execute("INSERT INTO proposals (proposal_id,user_id,session,draft) VALUES (%s,%s,%s,%s)",
                             (agent.proposal_id, *agent.owner, Jsonb(agent.draft)))
            if agent.ticket_id:
                conn.execute("UPDATE proposals SET ticket_id=%s WHERE proposal_id=%s",
                             (agent.ticket_id, agent.proposal_id))
            if isinstance(body, Chat):
                conn.execute("INSERT INTO messages VALUES (%s,%s,%s,%s,%s,%s)",
                             (row["request_id"], *agent.owner, body.text, row["answer"], agent.revision))
            row.update(proposal_id=agent.proposal_id, ticket_id=agent.ticket_id)
        trace.update(duration_ms=ms(start), write_ms=ms(write), state=row["state"])
        conn.execute("""
            UPDATE requests SET state=%(state)s, code=%(code)s, answer=%(answer)s,
                proposal_id=%(proposal_id)s, ticket_id=%(ticket_id)s, trace=%(trace)s
            WHERE request_id=%(request_id)s
        """, dict(row, trace=Jsonb(trace)))


class RequestStream(StreamingResponse):
    """Запрос занимает диалог с момента INSERT, даже если клиент не дождался заголовков."""

    def __init__(self, agent, body, row, start):
        self.agent, self.request, self.row, self.start = agent, body, row, start
        row.update(state="cancelled", code="disconnect")
        super().__init__(self.events(), media_type="text/event-stream")

    def save(self):
        with self.agent.conn:
            finish(self.agent, self.request, self.row, self.start)

    async def __call__(self, scope, receive, send):
        try:
            async with aclosing(self.body_iterator):
                await super().__call__(scope, receive, send)
        finally:
            # При обрыве во время отправки заголовков генератор ещё не запускался.
            if not self.agent.conn.closed:
                self.save()

    async def events(self):
        agent, body, row, start = self.agent, self.request, self.row, self.start
        trace = agent.trace
        try:
            async with asyncio.timeout_at(start + CONFIG["deadline_s"]):
                yield event("start", request_id=row["request_id"])
                async with slots:
                    trace["queue_ms"] = ms(start)
                    if isinstance(body, Confirm):
                        row["answer"] = await agent.confirm(body.proposal_id)
                        trace["ttft_ms"] = ms(start)
                    else:
                        async for text in agent.answer(body.text):
                            if text.strip() and trace["ttft_ms"] is None:
                                trace["ttft_ms"] = ms(start)
                            row["answer"] += text
                            yield event("text", text=text)
                    row.update(state="completed", code=None)
        except Failure as exc:
            row.update(state="failed", code=str(exc))
        except TimeoutError:
            row.update(state="failed", code="deadline")
        except Exception:
            logging.exception("Request %s failed", row["request_id"])
            row.update(state="failed", code="internal_error")
        finally:
            self.save()
        # Номер уже созданной заявки должен быть доступен для повтора до отправки текста.
        if isinstance(body, Confirm) and row["state"] == "completed":
            yield event("text", text=row["answer"])
        yield end(row)


def submit(body, authorization):
    start = perf_counter()
    token = bearer(authorization)
    user = identity(token)
    conn = connect(SPACE)
    try:
        agent = Agent(conn, SPACE, token, user, body.session, PROFILE)
        payload = body.model_dump()
        row = conn.execute("""
            INSERT INTO requests (request_id,user_id,session,idempotency_key,payload,trace)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING *
        """, (uuid4().hex, *agent.owner, body.idempotency_key, Jsonb(payload), Jsonb(agent.trace))).fetchone()
        if row:
            return RequestStream(agent, body, row, start)
        old = conn.execute("SELECT * FROM requests WHERE user_id=%s AND idempotency_key=%s",
                           (user["user_id"], body.idempotency_key)).fetchone()
        if old and old["payload"] != payload:
            raise HTTPException(409, "key_conflict")
        if not old or old["state"] == "running":
            raise HTTPException(409, "session_busy")
        conn.close()
        return StreamingResponse(replay(old), media_type="text/event-stream")
    except Exception:
        conn.close()
        raise


@app.post("/chat")
async def chat(body: Chat, authorization: auth.Authorization):
    return submit(body, authorization)


@app.post("/confirm")
async def confirm(body: Confirm, authorization: auth.Authorization):
    return submit(body, authorization)
