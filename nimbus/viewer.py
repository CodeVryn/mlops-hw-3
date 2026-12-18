"""Локальный просмотр последних трейсов владельца с деталями отдельных вызовов."""

import json
from html import escape

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .common import connect, identity

app = FastAPI(title="NimbusDesk Traces")


@app.get("/health")
def health():
    with connect() as db:
        db.execute("SELECT request_id FROM requests LIMIT 1")
    return {"ok": True}


@app.get("/", response_class=HTMLResponse)
def traces(auth: HTTPBasicCredentials = Depends(HTTPBasic())):
    user = identity(auth.password)
    if auth.username != user["user_id"]:
        raise HTTPException(403)
    with connect() as db:
        rows = db.execute("""
            SELECT request_id, session, created_at, state, code, trace, answer
            FROM requests WHERE user_id=%s ORDER BY created_at DESC LIMIT 50
        """, (user["user_id"],)).fetchall()

    html = """<!DOCTYPE html><html lang="ru"><meta charset="utf-8"><title>NimbusDesk</title>
    <style>body{font:16px system-ui;margin:3rem auto;max-width:70rem;color:#18323a}
    details{padding:1rem;border-bottom:1px solid #ccd}summary{cursor:pointer}
    pre{background:#f2f6f7;padding:1rem;white-space:pre-wrap;overflow-wrap:anywhere}</style>
    <h1>NimbusDesk · последние 50 запросов</h1><p>Время до первого текста и полная длительность в мс</p>"""
    for row in rows:
        t = row["trace"]
        title = (f"{row['created_at']:%H:%M:%S} UTC · {row['session']} · {t['versions']['config']} · "
                 f"{row['state']} · {t.get('ttft_ms')} / {t.get('duration_ms')} · {row['request_id']}")
        body = json.dumps(row, ensure_ascii=False, default=str, indent=2)
        html += f"<details><summary>{escape(title)}</summary><pre>{escape(body)}</pre></details>"
    return html + "</html>"
