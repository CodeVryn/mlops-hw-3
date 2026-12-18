import time

import httpx

with httpx.Client(trust_env=False, timeout=6) as client:
    for _ in range(20):
        try:
            checks = client.get("http://localhost:8000/health").raise_for_status().json()
            checks["viewer"] = client.get("http://viewer:8000/health").raise_for_status().json()["ok"]
            if checks["ok"] and checks["viewer"]:
                break
        except httpx.HTTPError:
            pass
        time.sleep(1)
    else:
        raise SystemExit("Один из обязательных сервисов не готов")
    print(checks)
