"""
API test script (3.3) - calls every endpoint of our API, checks the HTTP status
code and saves request/response pairs to evidence/api_test_results.json.
Also calls two Prefect built-in endpoints directly.

Start Prefect + run_pipeline.py + uvicorn first, then:
    python scripts/smoke_test.py
"""

import json
import os
import sys
from datetime import datetime
from pathlib import Path

import httpx

BASE_URL = os.getenv("APP_API_URL", "http://127.0.0.1:8000")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from prefect_config import prefect_api  # noqa: E402

_url, PREFECT_API_KEY = prefect_api()
PREFECT_API_URL = _url or "http://127.0.0.1:4200/api"
EVIDENCE = Path(__file__).resolve().parents[1] / "evidence" / "api_test_results.json"


def shorten(body, limit=1500):
    text = json.dumps(body, indent=2)
    return body if len(text) <= limit else text[:limit] + "\n... (truncated)"


def main():
    results, failed = [], 0
    with httpx.Client(timeout=30) as c:
        latest = c.get(f"{BASE_URL}/api/v1/prefect/flow-runs?limit=1").json()
        run_id = latest[0]["id"] if isinstance(latest, list) and latest else "00000000-0000-0000-0000-000000000000"

        checks = [
            # (name, method, url, expected status)
            ("Health check", "GET", f"{BASE_URL}/api/v1/health", 200),
            ("Prefect application details", "GET", f"{BASE_URL}/api/v1/prefect/details", 200),
            ("List flows", "GET", f"{BASE_URL}/api/v1/prefect/flows", 200),
            ("List deployments", "GET", f"{BASE_URL}/api/v1/prefect/deployments", 200),
            ("Recent flow runs", "GET", f"{BASE_URL}/api/v1/prefect/flow-runs?limit=5", 200),
            ("Flow run + task runs", "GET", f"{BASE_URL}/api/v1/prefect/flow-runs/{run_id}", 200),
            ("Flow run logs", "GET", f"{BASE_URL}/api/v1/prefect/logs?limit=10", 200),
            ("Pipeline results - model section", "GET", f"{BASE_URL}/api/v1/results/model", 200),
            ("Run history", "GET", f"{BASE_URL}/api/v1/history?limit=5", 200),
            ("Trigger pipeline run", "POST", f"{BASE_URL}/api/v1/pipeline/run", 202),
            # negative tests
            ("Unknown result section", "GET", f"{BASE_URL}/api/v1/results/abc", 404),
            ("Unknown flow run id", "GET",
             f"{BASE_URL}/api/v1/prefect/flow-runs/00000000-0000-0000-0000-000000000000", 404),
            ("Invalid query parameter", "GET", f"{BASE_URL}/api/v1/prefect/flow-runs?limit=0", 422),
            ("Invalid UUID", "GET", f"{BASE_URL}/api/v1/prefect/flow-runs/not-a-uuid", 422),
            # Prefect built-in API called directly
            ("Prefect flow runs count (direct)", "POST", f"{PREFECT_API_URL}/flow_runs/count", 200),
            ("Prefect deployments filter (direct)", "POST", f"{PREFECT_API_URL}/deployments/filter", 200),
        ]

        for name, method, url, expected in checks:
            headers = {}
            body = None
            if url.startswith(PREFECT_API_URL):
                if PREFECT_API_KEY:
                    headers["Authorization"] = f"Bearer {PREFECT_API_KEY}"
                if method == "POST":
                    body = {"limit": 5} if url.endswith("/filter") else {}
            r = c.request(method, url, json=body, headers=headers)
            try:
                resp = r.json()
            except ValueError:
                resp = r.text
            ok = r.status_code == expected
            failed += not ok
            print(f"[{'PASS' if ok else 'FAIL'}] {method:4} {url} -> {r.status_code} (expected {expected})")
            results.append({"test": name, "method": method, "url": url, "request_body": body,
                            "expected_status": expected, "status_code": r.status_code, "passed": ok,
                            "elapsed_ms": round(r.elapsed.total_seconds() * 1000, 1),
                            "response": shorten(resp)})

    EVIDENCE.parent.mkdir(exist_ok=True)
    EVIDENCE.write_text(json.dumps({"run_at": datetime.now().isoformat(timespec="seconds"),
                                    "passed": len(results) - failed, "total": len(results),
                                    "results": results}, indent=2), encoding="utf-8")
    print(f"\n{len(results) - failed}/{len(results)} tests passed. Saved to {EVIDENCE}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
