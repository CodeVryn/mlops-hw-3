"""Локальное переключение на отдельной схеме. Рабочие диалоги не изменяются."""

import json
import os
from uuid import uuid4

from nimbus.common import connect, drop_space, init_space
from .evaluate import REPORTS, application, request


def demonstrate(space):
    rows = []
    for profile in ["baseline", "candidate", "baseline"]:
        with application(space, profile, None) as client:
            client.headers["Authorization"] = "Bearer " + os.environ["TOKEN_ALICE"]
            step = dict(operation="message", user_id="alice", session="rollout",
                        text="Какой у моей организации фактический тариф?", errors=[])
            request(client, step, None)
            trace = step["trace"]
            if (trace["versions"]["config"] != profile or step["state"] != "completed"
                    or step["errors"] or len(trace["history"]) != len(rows)):
                raise RuntimeError("После переключения не совпали версия или история")
            if rows and trace["history"][-1]["answer"] != rows[-1]["answer"]:
                raise RuntimeError("Пропал последний ответ")
            rows.append(step)
            print(profile, step["request_id"], "history", len(trace["history"]), step["answer"])

    with connect(space) as db:
        if db.execute("SELECT count(*) AS n FROM messages").fetchone()["n"] != len(rows):
            raise RuntimeError("Некорректное число сохранённых сообщений")
    (REPORTS / "rollout.json").write_text(json.dumps(rows, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    name = "test_" + uuid4().hex
    try:
        init_space(name)
        demonstrate(name)
    finally:
        drop_space(name)
