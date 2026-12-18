import os
import re
import textwrap
from functools import cache, lru_cache
from pathlib import Path
from typing import Literal

import numpy as np
import onnxruntime as ort
from pydantic import BaseModel, ConfigDict, Field
from tokenizers import Tokenizer

from .model import CONFIG

CHUNK_SIZE = CONFIG["chunk_size"]
INDEX_VERSION = f"e5-small-v1-{CHUNK_SIZE}"


class KnowledgeQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    query: str = Field(pattern=r"\S")


class Chunk(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    document_id: str
    version: int
    chunk_id: int
    title: str
    text: str
    scope: Literal["public", "tenant", "operator"]
    tenant_id: str | None
    score: float
    source_kind: str


@cache
def _model():
    directory = Path(os.getenv("EMBED_DIR", "/models/e5"))
    tokenizer = Tokenizer.from_file(str(directory / "tokenizer.json"))
    tokenizer.enable_truncation(max_length=512)
    options = ort.SessionOptions()
    options.intra_op_num_threads = 2
    session = ort.InferenceSession(str(directory / "model.onnx"), options, providers=["CPUExecutionProvider"])
    return tokenizer, session


def _embed(text):
    tokenizer, session = _model()
    tokens = tokenizer.encode(text)
    inputs = {
        "input_ids": tokens.ids,
        "attention_mask": tokens.attention_mask,
        "token_type_ids": tokens.type_ids,
    }
    batch = {part.name: np.array([inputs[part.name]], dtype=np.int64) for part in session.get_inputs()}
    # По одной строке без дополнения до общей длины. Усредняем только её токены.
    hidden = session.run(None, batch)[0]
    return str(hidden[0].mean(axis=0).tolist())


@lru_cache(maxsize=256)
def _document_vector(title, text):
    return _embed(f"passage: {title}\n{text}")


def init(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS knowledge_chunks (
            document_id text, version int, chunk_id int,
            title text NOT NULL, text text NOT NULL, scope text NOT NULL,
            tenant_id text, source_kind text NOT NULL, embedding vector(384) NOT NULL,
            PRIMARY KEY (document_id, version, chunk_id)
        );
        CREATE TABLE IF NOT EXISTS memories (
            user_id text, key text, version int NOT NULL,
            value text, deleted boolean NOT NULL,
            PRIMARY KEY (user_id, key)
        );
        CREATE TABLE IF NOT EXISTS memory_vectors (
            user_id text, key text, version int NOT NULL, embedding vector(384) NOT NULL,
            PRIMARY KEY (user_id, key),
            FOREIGN KEY (user_id, key) REFERENCES memories
        )
    """)


def seed(conn, documents: list[dict]):
    """Заменяет весь снимок справки за одну транзакцию. Память и обращения сохраняются."""
    chunks = []
    for doc in documents:
        if doc["status"] != "current":
            continue
        for number, text in enumerate(textwrap.wrap(doc["text"], CHUNK_SIZE), start=1):
            chunks.append((
                doc["document_id"], doc["version"], number, doc["title"], text,
                doc["scope"], doc["tenant_id"], doc["source_kind"], _document_vector(doc["title"], text),
            ))

    with conn.transaction(), conn.cursor() as cur:
        # Два одновременных запуска seed могут попытаться вставить одинаковые ключи.
        cur.execute("LOCK TABLE knowledge_chunks IN EXCLUSIVE MODE")
        cur.execute("DELETE FROM knowledge_chunks")
        cur.executemany("INSERT INTO knowledge_chunks VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)", chunks)


def _terms(text):
    return {word for word in re.findall(r"\w+(?:-\w+)*", text.casefold()) if len(word) >= 3}


def search(conn, user: dict, query: str, *, k: int, rerank: bool) -> list[dict]:
    # Корпус маленький. Ранжируем все доступные фрагменты без приближённого поиска.
    rows = conn.execute("""
        SELECT document_id, version, chunk_id, title, text, scope, tenant_id, source_kind,
               1 - (embedding <=> %s::vector) AS score
        FROM knowledge_chunks
        WHERE scope = 'public'
           OR (tenant_id = %s AND (scope = 'tenant' OR (scope = 'operator' AND %s = 'operator')))
        ORDER BY document_id, version, chunk_id
    """, (_embed("query: " + query), user["tenant_id"], user["role"])).fetchall()
    terms = _terms(query)
    if rerank and terms:
        for row in rows:
            matched = terms & _terms(row["title"] + " " + row["text"])
            row["score"] += CONFIG["lexical_weight"] * len(matched) / len(terms)
    return sorted(rows, key=lambda row: row["score"], reverse=True)[:k]


def _index_fact(conn, fact):
    vector = _embed(f"passage: {fact['key']} {fact['value']}")
    conn.execute("""
        INSERT INTO memory_vectors VALUES (%s, %s, %s, %s::vector)
        ON CONFLICT (user_id, key) DO UPDATE
        SET version = excluded.version, embedding = excluded.embedding
    """, (fact["user_id"], fact["key"], fact["version"], vector))


def set_memory(conn, user: dict, key: str, value: str | None) -> dict:
    with conn.transaction():
        fact = conn.execute("""
            INSERT INTO memories (user_id, key, version, value, deleted) VALUES (%s, %s, 1, %s, %s)
            ON CONFLICT (user_id, key) DO UPDATE
            SET version = memories.version + 1, value = excluded.value, deleted = excluded.deleted
            RETURNING *
        """, (user["user_id"], key, value, value is None)).fetchone()
        # При удалении оставляем устаревший вектор до перестройки индекса.
        if not fact["deleted"]:
            _index_fact(conn, fact)
    return {field: fact[field] for field in ("key", "version", "deleted")}


def recall(conn, user: dict, query: str, k: int) -> list[dict]:
    return conn.execute("""
        SELECT key, value, version, 1 - (embedding <=> %s::vector) AS score
        FROM memory_vectors JOIN memories USING (user_id, key, version)
        WHERE user_id = %s AND NOT deleted
        ORDER BY score DESC, key LIMIT %s
    """, (_embed("query: " + query), user["user_id"], k)).fetchall()


def rebuild(conn):
    with conn.transaction():
        # Пока читаем факты, блокируем их изменение, чтобы не записать старый вектор поверх нового.
        conn.execute("LOCK TABLE memories IN SHARE MODE")
        conn.execute("DELETE FROM memory_vectors")
        for fact in conn.execute("SELECT * FROM memories WHERE NOT deleted").fetchall():
            _index_fact(conn, fact)
