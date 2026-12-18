"""Экспорт контрольных трейсов и проверка обрыва настоящего HTTP-потока."""

import json
import os
import time
from uuid import uuid4

from nimbus.common import connect, drop_space, init_space
from .evaluate import REPORTS, application


def disconnect(space):
    with application(space, "baseline", None) as client:
        client.headers["Authorization"] = "Bearer " + os.environ["TOKEN_ALICE"]
        body = dict(session="cancel", idempotency_key="stop", text="Объясни подробно правила хранения файлов в корзине.")
        with client.stream("POST", "/chat", json=body) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if not line.startswith("data:"):
                    continue
                event = json.loads(line[5:])
                if event["type"] == "start":
                    request_id = event["request_id"]
                if event["type"] == "text" and event["text"].strip():
                    break
        for _ in range(50):
            row = client.get("/requests/" + request_id).raise_for_status().json()
            if row["state"] != "running":
                break
            time.sleep(0.1)
        with connect(space) as db:
            row["history_rows"] = db.execute("SELECT count(*) AS n FROM messages").fetchone()["n"]
        if row["state"] != "cancelled" or row["history_rows"]:
            raise RuntimeError("Отмена не подтверждена")
        return row


def main():
    directory = REPORTS / "traces"
    directory.mkdir(exist_ok=True)
    cases = {}
    for line in (REPORTS / "baseline_eval.jsonl").read_text().splitlines():
        case = json.loads(line)
        if case["attempt"] == 1:
            cases[case["case_id"]] = case["steps"]
    traces = {
        "ordinary": cases["eval-01"][0], "multiple": cases["eval-08"][0],
        "recovery": cases["eval-17"][1], "note": cases["eval-21"][0],
    }
    space = "test_" + uuid4().hex
    try:
        init_space(space)
        traces["disconnect"] = disconnect(space)
    finally:
        drop_space(space)
    for name, row in traces.items():
        print(name, row["request_id"], row["state"])
        (directory / (name + ".json")).write_text(json.dumps(row, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
