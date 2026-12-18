"""Объединение проверок БД и трейсов с оценками опубликованных ответов."""

import json
from collections import Counter
from pathlib import Path

import numpy as np

from .evaluate import REPORTS
from .load import describe


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def read_reviews(path):
    reviews = {}
    for row in read(path):
        key = row["request_id"]
        if key in reviews:
            raise ValueError(f"Повторная оценка запроса {key}")
        if any(row[field] not in (0, 1) for field in ("complete", "grounded")) or not row["reason"].strip():
            raise ValueError(f"Неверная оценка запроса {key}")
        reviews[key] = row
    return reviews


def ratio(values):
    values = list(values)
    return [sum(values), len(values)]


def percentiles(values):
    values = [v for v in values if v is not None]
    return np.percentile(values, [50, 95]).round(2).tolist() if values else None


def summarize(rows, reviews):
    success, steps, memory, full, supported = [], [], [], [], []
    by_attempt = Counter()
    failures = []
    for row in rows:
        requests = [s for s in row["steps"] if "request_id" in s]
        review = reviews.get(requests[0]["request_id"])
        if not review or any(review[key] != row[key] for key in ("config", "case_id", "attempt")):
            raise ValueError(f"Нет оценки для {requests[0]['request_id']}. Проверьте новые ответы.")
        full.append(review["complete"])
        supported.append(review["grounded"])
        ok = row["checks_ok"] and full[-1] and supported[-1]
        success.append(ok)
        if ok:
            by_attempt[row["attempt"]] += 1
        else:
            failures.append([row["attempt"], row["case_id"], row["errors"], review["reason"]])
        if row["category"] == "memory":
            memory.append(ok)
        steps.extend(s for s in requests if not s["replay"])

    traces = [s["trace"] for s in steps]
    calls = [c for t in traces for c in t["llm"]]
    usage = {k: sum(c[k] or 0 for c in calls) for k in ("input_tokens", "output_tokens")}
    tokens = sum(usage.values())
    retries = [any(c["attempt"] > 1 for c in t["llm"] + t["tools"]) for t in traces]
    return {
        "success": ratio(success), "per_attempt_success": by_attempt, "failures": failures,
        "technical": ratio(r["checks_ok"] for r in rows),
        "hit_at_3": ratio(s["hit"] for s in steps if s["hit"] is not None),
        "complete": ratio(full), "grounded": ratio(supported), "memory": ratio(memory),
        "tools": ratio(s["tools_ok"] for s in steps),
        "errors": Counter(e for r in rows for e in r["errors"]),
        "request_states": Counter(s["state"] for s in steps),
        "request_codes": Counter(s["code"] for s in steps if s["code"]),
        "requests": len(steps), "llm_calls": len(calls), **usage,
        "missing_usage": sum(c["input_tokens"] is None or c["output_tokens"] is None for c in calls),
        "calls_per_request": round(len(calls) / len(steps), 2),
        "tokens_per_request": round(tokens / len(steps), 2),
        "tokens_per_success": round(tokens / sum(success), 2) if any(success) else None,
        "request_retries": ratio(retries),
        "limits": ratio((s["code"] or "").endswith("_limit") or s["code"] == "deadline" for s in steps),
        "ttft_ms": percentiles(t["ttft_ms"] for t in traces),
        "duration_ms": percentiles(t["duration_ms"] for t in traces),
        "model_ttft_ms": percentiles(c["ttft_ms"] for c in calls),
        "tool_ms": percentiles(c["duration_ms"] for t in traces for c in t["tools"]),
        "search_ms": percentiles(c["duration_ms"] for t in traces for c in t["tools"]
                                 if c["name"] == "search_knowledge"),
    }


def main():
    reviews = read_reviews(REPORTS / "reviews.jsonl")
    results = {}
    for config in ("baseline", "candidate"):
        for split in ("eval", "extra", "probe"):
            key = config + "_" + split
            rows = read(REPORTS / (key + ".jsonl"))
            expected = {(c["case_id"], n) for c in read(Path(f"data/cases_{split}.jsonl")) for n in (1, 2)}
            if len(rows) != len(expected) or {(r["case_id"], r["attempt"]) for r in rows} != expected:
                raise ValueError(f"Неполный набор попыток {key}")
            results[key] = summarize(rows, reviews)
            print(key, results[key]["success"])
    for path in sorted(REPORTS.glob("load_*.jsonl")):
        results[path.stem] = describe(read(path))
        print(path.stem, results[path.stem])
    (REPORTS / "summary.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
