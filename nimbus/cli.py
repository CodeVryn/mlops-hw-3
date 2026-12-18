import argparse
import json
import os
from uuid import uuid4

import httpx


def main():
    parser = argparse.ArgumentParser(description="NimbusDesk")
    parser.add_argument("--user", default="alice")
    parser.add_argument("--session", default="demo")
    parser.add_argument("--key", default=uuid4().hex)
    parser.add_argument("command", choices=["ask", "remember", "forget", "confirm", "trace"])
    parser.add_argument("value")
    parser.add_argument("fact", nargs="?")
    args = parser.parse_args()
    headers = {"Authorization": "Bearer " + os.environ["TOKEN_" + args.user.upper()]}
    with httpx.Client(base_url="http://localhost:8000", headers=headers, trust_env=False, timeout=70) as client:
        if args.command in ("remember", "forget"):
            if args.command == "remember" and not args.fact:
                parser.error("Укажите значение факта")
            value = args.fact if args.command == "remember" else None
            print(client.post("/memory", json=dict(key=args.value, value=value)).raise_for_status().json())
        elif args.command == "trace":
            print(json.dumps(client.get("/requests/" + args.value).raise_for_status().json(),
                             indent=2, ensure_ascii=False))
        else:
            body = dict(session=args.session, idempotency_key=args.key)
            url = "/chat" if args.command == "ask" else "/confirm"
            body["text" if url == "/chat" else "proposal_id"] = args.value
            with client.stream("POST", url, json=body) as response:
                response.raise_for_status()
                for line in response.iter_lines():
                    if line.startswith("data:"):
                        event = json.loads(line[5:])
                        if event["type"] == "text":
                            print(event["text"], end="", flush=True)
                        else:
                            print("\n", event, flush=True)


if __name__ == "__main__":
    main()
