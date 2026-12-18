"""Внутренний HTTP-сервис учётных записей, статусов и обращений NimbusDesk."""

import json
import os
from pathlib import Path
from secrets import compare_digest
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Response
from psycopg import sql

from .common import bearer, connect, identity
from .tools import Account, Args, CreateTicket, Service, ServiceStatus, Ticket, TicketId

app = FastAPI(title="NimbusDesk")
STATE = Path(__file__).resolve().parents[1] / "data" / "service_state.json"


def init(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS accounts (
            tenant_id text PRIMARY KEY, name text NOT NULL, plan text NOT NULL,
            region text NOT NULL, storage_used_gib integer NOT NULL,
            storage_limit_gib integer NOT NULL
        );
        CREATE TABLE IF NOT EXISTS service_statuses (
            service_id text, region text, status text NOT NULL, incident_id text,
            description text NOT NULL, PRIMARY KEY (service_id, region)
        );
        CREATE SEQUENCE IF NOT EXISTS ticket_number START 1000;
        CREATE TABLE IF NOT EXISTS tickets (
            ticket_id text PRIMARY KEY DEFAULT ('T' || nextval('ticket_number')),
            user_id text NOT NULL, tenant_id text NOT NULL REFERENCES accounts,
            service_id text NOT NULL, subject text NOT NULL, description text NOT NULL,
            priority text NOT NULL, status text NOT NULL DEFAULT 'open',
            proposal_id text UNIQUE
        )
    """)


def seed(conn):
    state = json.loads(STATE.read_text(encoding="utf-8"))
    with conn.transaction():
        for table, model in (("accounts", Account), ("service_statuses", ServiceStatus),
                             ("tickets", Ticket)):
            keys = model.model_fields
            query = sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
                sql.Identifier(table),
                sql.SQL(", ").join(map(sql.Identifier, keys)),
                sql.SQL(", ").join(map(sql.Placeholder, keys)),
            )
            for row in state[table]:
                conn.execute(query, model.model_validate(row).model_dump())


def authenticate(authorization: str = Header(""), x_domain_secret: str = Header("")):
    if not x_domain_secret or not compare_digest(x_domain_secret, os.environ["DOMAIN_SECRET"]):
        raise HTTPException(403, "denied")
    return identity(bearer(authorization))


User = Annotated[dict, Depends(authenticate)]
Space = Annotated[str, Header(alias="X-Space")]


@app.get("/health")
def health():
    with connect() as conn:
        conn.execute("SELECT 1")
    return {"ok": True}


@app.post("/tools/get_account", response_model=Account)
def get_account(args: Args, user: User, space: Space):
    with connect(space) as conn:
        row = conn.execute("SELECT * FROM accounts WHERE tenant_id=%s",
                           (user["tenant_id"],)).fetchone()
    if not row:
        raise HTTPException(404, "denied")
    return row


@app.post("/tools/get_service_status", response_model=ServiceStatus)
def get_service_status(args: Service, user: User, space: Space):
    with connect(space) as conn:
        row = conn.execute("""
            SELECT s.* FROM service_statuses s JOIN accounts a USING (region)
             WHERE a.tenant_id=%s AND s.service_id=%s
        """, (user["tenant_id"], args.service_id)).fetchone()
    if not row:
        raise HTTPException(404, "denied")
    return row


@app.post("/tools/get_ticket", response_model=Ticket)
def get_ticket(args: TicketId, user: User, space: Space):
    is_operator = user["role"] == "operator"
    with connect(space) as conn:
        row = conn.execute("""
            SELECT * FROM tickets WHERE ticket_id=%s AND tenant_id=%s
                AND (user_id=%s OR %s)
        """, (args.ticket_id, user["tenant_id"], user["user_id"], is_operator)).fetchone()

    # По отказу нельзя отличить чужое обращение от несуществующего.
    if not row:
        raise HTTPException(404, "denied")
    row.pop("proposal_id")
    return row


class LostResponse(Response):
    async def __call__(self, scope, receive, send):
        # Отправляем только заголовки. Uvicorn закроет соединение без тела ответа.
        await send({"type": "http.response.start", "status": 200, "headers": []})


@app.post("/tools/create_ticket", response_model=Ticket)
def create_ticket(args: CreateTicket, user: User, space: Space,
                  x_lose_response: bool = Header(False)):
    fields = dict(args.model_dump(), user_id=user["user_id"], tenant_id=user["tenant_id"])
    with connect(space) as conn, conn.transaction():
        row = conn.execute("""
            INSERT INTO tickets (user_id, tenant_id, proposal_id, service_id, subject,
                                 description, priority)
            VALUES (%(user_id)s, %(tenant_id)s, %(proposal_id)s, %(service_id)s,
                    %(subject)s, %(description)s, %(priority)s)
            ON CONFLICT (proposal_id) DO NOTHING RETURNING *
        """, fields).fetchone()

        created = row is not None
        if not created:
            row = conn.execute("SELECT * FROM tickets WHERE proposal_id=%s",
                               (args.proposal_id,)).fetchone()
            if any(row[key] != value for key, value in fields.items()):
                raise HTTPException(409, "conflict")

    if created and x_lose_response and space != "main":
        return LostResponse()
    row.pop("proposal_id")
    return row
