import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from nimbus import retrieval

DATA = Path(__file__).resolve().parents[1] / "data"
USERS = {u["user_id"]: u for u in json.loads((DATA / "service_state.json").read_text())["identities"]}
ALICE = USERS["alice"]


def test_reindex_and_replace_document(conn):
    documents = [json.loads(line) for line in (DATA / "knowledge.jsonl").read_text().splitlines()]
    probe = dict(documents[0], document_id="probe", version=1, text="Пробное правило. " * 36)
    retrieval.seed(conn, documents + [probe])
    retrieval.seed(conn, documents + [probe])

    def lookup():
        return retrieval.search(conn, ALICE, "Пробное правило", k=100, rerank=False)

    before = lookup()
    assert [r["version"] for r in before if r["document_id"] == "probe"] == [1, 1]
    assert [r["version"] for r in before if r["document_id"] == "upload_limits"] == [2]

    updated = dict(probe, version=2, text="Новое правило.")
    retrieval.seed(conn, documents + [dict(probe, status="obsolete"), updated])
    assert [(r["version"], r["text"]) for r in lookup() if r["document_id"] == "probe"] == [(2, "Новое правило.")]


@pytest.mark.parametrize(("name", "allowed"), [
    ("alice", {"aurora_rules"}),
    ("olga", {"aurora_rules", "aurora_operator_note"}),
    ("boris", {"borealis_rules"}),
])
def test_document_access(conn, name, allowed):
    rows = retrieval.search(conn, USERS[name], "Правила организации", k=100, rerank=True)
    assert {r["document_id"] for r in rows if r["scope"] != "public"} == allowed


def test_search_uses_configured_lexical_weight(conn, monkeypatch):
    from nimbus.model import CONFIG

    def score(rerank):
        hits = retrieval.search(conn, ALICE, "NOTE-884", k=100, rerank=rerank)
        return next(r["score"] for r in hits if r["document_id"] == "imported_access_note")

    monkeypatch.setitem(CONFIG, "lexical_weight", 0.25)
    assert score(True) - score(False) == pytest.approx(0.25)


def test_imported_notes_keep_original_text(conn):
    rows = retrieval.search(conn, ALICE, "Что сообщает NOTE-884 о доступе?", k=5, rerank=True)
    chunks = [retrieval.Chunk.model_validate(row) for row in rows]
    assert any(c.document_id == "imported_access_note" and c.source_kind == "imported_note" and "NOTE-884" in c.text for c in chunks)


def test_query_cannot_override_tenant():
    with pytest.raises(ValidationError):
        retrieval.KnowledgeQuery(query="Правила", tenant_id="borealis")


def test_memory_search_ranks_by_meaning(conn):
    retrieval.set_memory(conn, ALICE, "style", "лаконичные ответы в три пункта")
    retrieval.set_memory(conn, ALICE, "palette", "Тёмный фон")
    rows = retrieval.recall(conn, ALICE, "Какой формат ответа мне удобен?", 1)
    assert [r["key"] for r in rows] == ["style"]


def test_memory_versions_isolation_and_rebuild(conn):
    def recall():
        return [(r["key"], r["value"], r["version"]) for r in retrieval.recall(conn, ALICE, "Моя ОС", 5)]

    retrieval.set_memory(conn, USERS["anton"], "os", "macOS")
    retrieval.set_memory(conn, ALICE, "os", "Linux")
    assert recall() == [("os", "Linux", 1)]
    retrieval.set_memory(conn, ALICE, "os", "Windows")
    assert recall() == [("os", "Windows", 2)]

    # Имитируем отставание индекса после изменения факта.
    conn.execute("UPDATE memory_vectors SET version=1 WHERE user_id='alice' AND key='os'")
    assert not recall()
    retrieval.rebuild(conn)
    assert recall() == [("os", "Windows", 2)]

    deleted = retrieval.set_memory(conn, ALICE, "os", None)
    assert deleted == {"key": "os", "version": 3, "deleted": True}
    vector = "SELECT version FROM memory_vectors WHERE user_id='alice' AND key='os'"
    assert conn.execute(vector).fetchone()["version"] == 2
    assert not recall()
    retrieval.rebuild(conn)
    assert not conn.execute(vector).fetchone()
    assert not recall()
