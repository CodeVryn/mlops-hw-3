"""Потоковые запросы по HTTP с фиксированной смесью и отдельным прогревом."""

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter
from uuid import uuid4

import httpx
import numpy as np

from nimbus.common import drop_space, init_space
from nimbus.model import CONFIG, ms
from .evaluate import REPORTS, application

MIX = (
    "Какой у нас сейчас тариф?",
    "Какой максимальный размер файла на Team?",
    "Проверь, как работает загрузка в нашем регионе.",
    "Проверь статус обращения T100.",
    "Как долго на Team можно восстановить удалённый файл из корзины?",
)


def send(client, i):
    question = MIX[i % len(MIX)]
    body = dict(text=question, session=uuid4().hex, idempotency_key=uuid4().hex)
    row = dict(number=i + 1, question=question, state="failed", ttft_ms=None, answer="")
    start = perf_counter()
    try:
        with client.stream("POST", "/chat", json=body) as response:
            row["http"] = response.status_code
            response.raise_for_status()
            for line in response.iter_lines():
                if not line.startswith("data:"):
                    continue
                event = json.loads(line[5:])
                if event["type"] == "start":
                    row["request_id"] = event["request_id"]
                elif event["type"] == "text":
                    if row["ttft_ms"] is None and event["text"].strip():
                        row["ttft_ms"] = ms(start)
                    row["answer"] += event["text"]
                elif event["type"] in ("done", "error"):
                    row.update(state=event["state"], code=event.get("code"))
    except httpx.HTTPError as exc:
        row.update(state="failed", code=type(exc).__name__)
    row.update(duration_ms=ms(start), chars=len(row["answer"]))
    return row


def describe(rows):
    sample = [r for r in rows if not r["warmup"]]
    success = [r for r in sample if r["state"] == "completed" and r["ttft_ms"] is not None]
    stats = dict(count=len(sample), success=len(success), rps=round(len(sample) / sample[0]["wall_s"], 3))
    for key in ["ttft_ms", "duration_ms", "chars"]:
        values = [r[key] for r in success]
        stats[key] = np.percentile(values, [50, 95]).round(1).tolist() if values else None
    return stats


def measure(client, config, concurrency):
    client.headers["Authorization"] = "Bearer " + os.environ["TOKEN_ALICE"]
    rows = []
    for warmup, n in [(True, len(MIX)), (False, 30)]:
        with ThreadPoolExecutor(concurrency) as pool:
            start = perf_counter()
            batch = list(pool.map(lambda i: send(client, i), range(n)))
            wall = perf_counter() - start
        # Сбор сохранённых трейсов не входит в интервал нагрузки.
        for r in batch:
            r.update(warmup=warmup, concurrency=concurrency, wall_s=wall, config=config)
            if "request_id" in r:
                try:
                    trace = client.get("/requests/" + r["request_id"]).raise_for_status().json()["trace"]
                except httpx.HTTPError as exc:
                    r["trace_error"] = type(exc).__name__
                    continue
                r.update(versions=trace["versions"], queue_ms=trace.get("queue_ms"),
                         server_ms=trace.get("duration_ms"), server_ttft_ms=trace.get("ttft_ms"),
                         usage=[{key: c.get(key) for key in ("stage", "input_tokens", "output_tokens",
                                                            "state", "attempt", "ttft_ms", "duration_ms")}
                                for c in trace["llm"]])
        rows.extend(batch)
        print("warmup" if warmup else "measured", n, round(wall, 2), "s", flush=True)
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", choices=CONFIG["profiles"], required=True)
    parser.add_argument("--concurrency", type=int, choices=[1, 4, 8], required=True)
    args = parser.parse_args()
    space = "test_" + uuid4().hex
    try:
        init_space(space)
        with application(space, args.config, None) as client:
            rows = measure(client, args.config, args.concurrency)
        path = REPORTS / f"load_{args.config}_{args.concurrency}.jsonl"
        path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows))
        print(describe(rows))
    finally:
        drop_space(space)


if __name__ == "__main__":
    main()
