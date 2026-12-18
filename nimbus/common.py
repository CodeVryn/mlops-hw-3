"""Идентичности и изолированные схемы PostgreSQL для сервиса и экспериментов."""

import json
import os
import re
from pathlib import Path
from secrets import compare_digest

import psycopg
from fastapi import HTTPException
from psycopg import sql
from psycopg.rows import dict_row

DATA = Path(__file__).resolve().parents[1] / "data"
USERS = json.loads((DATA / "service_state.json").read_text())["identities"]


def bearer(authorization: str) -> str:
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token or not token.isascii():
        raise HTTPException(401, "invalid_token")
    return token


def identity(token: str) -> dict:
    for user in USERS:
        if token and compare_digest(token, os.environ["TOKEN_" + user["user_id"].upper()]):
            return user
    raise HTTPException(401, "invalid_token")


def connect(space="main"):
    if space != "main" and not re.fullmatch("test_[a-z0-9_]{1,48}", space):
        raise ValueError("invalid_space")
    return psycopg.connect(
        os.environ["DATABASE_URL"], autocommit=True, row_factory=dict_row, connect_timeout=3,
        options=f"-c search_path={space},public -c statement_timeout=5000",
    )


def init_space(space="main"):
    from . import domain, retrieval

    with connect(space) as conn:
        conn.execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(space)))
        conn.execute("""
            CREATE TABLE IF NOT EXISTS requests (
                request_id text PRIMARY KEY, user_id text NOT NULL, session text NOT NULL,
                idempotency_key text NOT NULL, payload jsonb NOT NULL,
                state text NOT NULL DEFAULT 'running', code text,
                answer text NOT NULL DEFAULT '', proposal_id text, ticket_id text,
                trace jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
                UNIQUE (user_id, idempotency_key)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS one_running ON requests (user_id, session)
                WHERE state='running';
            CREATE TABLE IF NOT EXISTS messages (
                request_id text PRIMARY KEY REFERENCES requests,
                user_id text NOT NULL, session text NOT NULL,
                question text NOT NULL, answer text NOT NULL,
                memory_revision bigint NOT NULL, created_at timestamptz DEFAULT now()
            );
            CREATE TABLE IF NOT EXISTS proposals (
                proposal_id text PRIMARY KEY, user_id text NOT NULL, session text NOT NULL,
                draft jsonb NOT NULL, active boolean NOT NULL DEFAULT true, ticket_id text
            );
        """)
        domain.init(conn)
        domain.seed(conn)
        retrieval.init(conn)
        retrieval.seed(conn, [json.loads(line) for line in (DATA / "knowledge.jsonl").read_text().splitlines()])


def drop_space(space):
    if not space.startswith("test_"):
        raise ValueError("test spaces only")
    with connect(space) as conn:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(space)))


if __name__ == "__main__":
    init_space()
