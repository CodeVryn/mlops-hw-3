"""Потоковый клиент модели и общий для всего запроса учёт бюджета."""

import asyncio
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter
from typing import Literal

import httpx
from pydantic import ValidationError

from .tools import Args

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config/agent.json").read_text())
PROMPTS = {p.stem: p.read_text() for p in (ROOT / "config").glob("*.md")}


def digest(*patterns):
    h = hashlib.sha256()
    for pattern in patterns:
        for path in sorted(ROOT.glob(pattern)):
            h.update(path.name.encode())
            h.update(path.read_bytes())
    return h.hexdigest()[:16]


VERSIONS = {
    "code": digest("nimbus/*.py", "requirements.txt"),
    "tools": digest("nimbus/tools.py", "nimbus/retrieval.py"),
    "corpus": digest("data/knowledge.jsonl", "data/service_state.json"),
    "settings": digest("config/*"),
}


class Plan(Args):
    route: Literal["knowledge", "personal", "account", "status", "ticket", "draft", "memory", "chat"]
    service: Literal["auth", "upload", "search"] | None


class Evidence(Args):
    sources: list[str]


class Failure(Exception):
    """Безопасный для клиента код завершения."""


def ms(start):
    return round((perf_counter() - start) * 1000, 2)


def serialize(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def context(stage, data, remaining):
    # Выбранные документы должны попасть в запрос целиком, иначе ссылки будут недостоверны.
    limit = min(CONFIG["max_input_chars"], remaining) - len(PROMPTS[stage])
    data = data.copy()
    for key in ("history", "memory"):
        if data.get(key):
            data[key] = data[key].copy()
        while data.get(key) and len(serialize(data)) > limit:
            if key == "history":
                data[key].pop(0)
            else:
                data[key].popitem()
    if len(serialize(data)) > limit:
        raise Failure("llm_limit")
    return [{"role": "system", "content": PROMPTS[stage]}, {"role": "user", "content": serialize(data)}]


async def stream_model(payload, record):
    url = os.environ["LLM_URL"].rstrip("/") + "/chat/completions"
    async with httpx.AsyncClient(timeout=CONFIG["llm_timeout_s"], trust_env=False) as client:
        async with client.stream("POST", url, json=payload) as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data:"):
                    continue
                raw = line[5:].strip()
                if raw == "[DONE]":
                    return
                item = json.loads(raw)
                if item.get("usage"):
                    record["input_tokens"] = item["usage"]["prompt_tokens"]
                    record["output_tokens"] = item["usage"]["completion_tokens"]
                for choice in item.get("choices", []):
                    if choice.get("finish_reason") == "length":
                        record["truncated"] = True
                    piece = choice.get("delta", {}).get("content")
                    if piece:
                        yield piece
    raise httpx.RemoteProtocolError("unexpected_end")


async def generate(trace, stage, data, check_memory):
    calls = trace["llm"]
    for attempt in range(CONFIG["attempts"]):
        tokens_left = CONFIG["max_total_tokens_out"] - sum(c["max_tokens"] for c in calls)
        if len(calls) >= CONFIG["max_llm"] or tokens_left <= 0:
            raise Failure("llm_limit")
        remaining = CONFIG["max_total_input_chars"] - sum(c["input_chars"] for c in calls)
        # История и факты могли устареть за время ожидания повтора.
        check_memory()
        messages = context(stage, data, remaining)
        size = sum(len(m["content"]) for m in messages)
        payload = {
            "model": CONFIG["model"], "temperature": CONFIG["temperature"], "seed": CONFIG["seed"],
            "max_tokens": min(CONFIG[stage + "_tokens"], tokens_left),
            "stream": True, "stream_options": {"include_usage": True}, "messages": messages,
        }
        if stage in ("plan", "evidence"):
            schema = Plan.model_json_schema() if stage == "plan" else Evidence.model_json_schema()
            if stage == "evidence":
                schema["properties"]["sources"]["items"]["enum"] = [d["source"] for d in data["documents"]]
                schema["properties"]["sources"]["maxItems"] = len(data["documents"])
            payload["response_format"] = {"type": "json_schema", "json_schema": {
                "name": stage, "schema": schema,
            }}

        record = dict(payload, stage=stage, prompt_version=digest(f"config/{stage}.md"),
                      input_chars=size, attempt=attempt + 1, input_tokens=None, output_tokens=None,
                      ttft_ms=None, state="cancelled", cost=None, cost_reason="local_gpu")
        calls.append(record)
        start = perf_counter()
        emitted = False
        try:
            async for piece in stream_model(payload, record):
                if record["ttft_ms"] is None and piece.strip():
                    record["ttft_ms"] = ms(start)
                emitted = True
                yield piece
            if record["ttft_ms"] is None:
                record["state"] = "empty"
                raise Failure("empty_response")
            if record.get("truncated"):
                record["state"] = "limit"
                raise Failure("output_limit")
            record["state"] = "completed"
            return
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
            record.update(state="error", error=str(status or type(exc).__name__))
            if emitted or (status and status < 500 and status != 429) or attempt + 1 == CONFIG["attempts"]:
                raise Failure("llm_error") from exc
        finally:
            record["duration_ms"] = ms(start)
        await asyncio.sleep(CONFIG["backoff_s"])


async def structured(trace, stage, data, check_memory):
    raw = "".join([piece async for piece in generate(trace, stage, data, check_memory)])
    try:
        schema = Plan if stage == "plan" else Evidence
        return schema.model_validate_json(raw)
    except ValidationError:
        raise Failure("invalid_plan") from None
