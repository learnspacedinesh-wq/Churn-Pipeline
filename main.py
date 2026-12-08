"""
FastAPI service for the churn project.

Two groups of endpoints:
  * /api/v1/results...  -> output of the latest pipeline run (latest.json)
  * /api/v1/prefect/... -> application details read live from Prefect's
                           built-in REST API (flow, deployment, schedule,
                           flow runs, task runs, logs)

Works with a local Prefect server and with Prefect Cloud. The Prefect URL/key are
taken from the environment or, if not set, from the active Prefect profile
(e.g. after `prefect cloud login`).
"""

import asyncio
import json
import os
from pathlib import Path
from uuid import UUID

import httpx
from fastapi import FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

from prefect_config import prefect_api

BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = Path(os.getenv("PIPELINE_OUTPUT_DIR", BASE_DIR / "output"))
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

_url, PREFECT_API_KEY = prefect_api()
PREFECT_API_URL = _url or "http://127.0.0.1:4200/api"  # default = local Prefect server
FLOW_NAME = "telecom-customer-churn-analysis"
DEPLOYMENT_NAME = "telecom-churn-every-2-minutes"
IS_CLOUD = "api.prefect.cloud" in PREFECT_API_URL


def prefect_ui_url():
    """Link to the Prefect dashboard (local UI or Prefect Cloud workspace)."""
    if os.getenv("PREFECT_UI_URL"):
        return os.getenv("PREFECT_UI_URL")
    if IS_CLOUD:
        # https://api.prefect.cloud/api/accounts/<a>/workspaces/<w> -> https://app.prefect.cloud/account/<a>/workspace/<w>
        return (PREFECT_API_URL.replace("api.prefect.cloud/api/accounts", "app.prefect.cloud/account")
                .replace("/workspaces/", "/workspace/"))
    return PREFECT_API_URL.removesuffix("/api")


app = FastAPI(
    title="Telecom Churn Analytics API",
    description="Assignment 1 (AIMLCZG549) - pipeline results and live application details "
                "from the Prefect built-in REST API.",
    version="1.1.0",
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"])
app.mount("/artifacts", StaticFiles(directory=OUTPUT_DIR), name="artifacts")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
async def prefect(method, path, body=None):
    """Call the Prefect REST API and turn failures into proper HTTP errors."""
    headers = {"Authorization": f"Bearer {PREFECT_API_KEY}"} if PREFECT_API_KEY else {}
    url = f"{PREFECT_API_URL}/{path.lstrip('/')}"
    try:
        async with httpx.AsyncClient(timeout=15.0, headers=headers) as client:
            resp = await client.request(method, url, json=body)
    except httpx.RequestError as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE,
                            f"Prefect API not reachable at {PREFECT_API_URL} ({exc.__class__.__name__}). "
                            "Run `prefect cloud login` (or start `prefect server start`) and restart the API.") from exc
    if resp.status_code in (401, 403):
        raise HTTPException(status.HTTP_502_BAD_GATEWAY,
                            "Prefect rejected the API key - run `prefect cloud login` again.")
    if resp.status_code == 404:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Prefect returned 404 for {path}")
    if resp.status_code >= 400:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY,
                            f"Prefect API error {resp.status_code} for {path}: {resp.text[:300]}")
    return resp.json() if resp.content else None


def read_json(name):
    path = OUTPUT_DIR / name
    if not path.is_file():
        raise HTTPException(status.HTTP_404_NOT_FOUND,
                            "No pipeline results yet - start the scheduled flow (run_pipeline.py) first.")
    return json.loads(path.read_text(encoding="utf-8"))


async def get_flow_and_deployment():
    flows, deployments = await asyncio.gather(
        prefect("POST", "flows/filter", {"flows": {"name": {"any_": [FLOW_NAME]}}, "limit": 1}),
        prefect("POST", "deployments/filter",
                {"deployments": {"name": {"any_": [DEPLOYMENT_NAME]}}, "limit": 1}),
    )
    return (flows[0] if flows else None), (deployments[0] if deployments else None)


def run_filter(deployment_id, state_types=None, exclude=None):
    f = {"deployment_id": {"any_": [deployment_id]}}
    if state_types:
        f["state"] = {"type": {"any_": state_types}}
    if exclude:
        f["state"] = {"type": {"not_any_": exclude}}
    return f


def short_run(run):
    if not run:
        return None
    return {
        "id": run.get("id"),
        "name": run.get("name"),
        "state": run.get("state_name") or (run.get("state") or {}).get("name"),
        "start_time": run.get("start_time"),
        "end_time": run.get("end_time"),
        "duration_seconds": run.get("total_run_time"),
        "expected_start_time": run.get("expected_start_time"),
        "auto_scheduled": run.get("auto_scheduled"),
    }


def schedule_text(deployment):
    for item in deployment.get("schedules") or []:
        sch = item.get("schedule") or {}
        if sch.get("interval") is not None:
            seconds = int(sch["interval"])
            return f"Every {seconds} seconds ({seconds // 60} minutes)", item.get("active", True)
        if sch.get("cron"):
            return f"Cron: {sch['cron']}", item.get("active", True)
    return "No schedule", False


# ---------------------------------------------------------------------------
# application / pipeline result endpoints
# ---------------------------------------------------------------------------
@app.get("/api/v1/health", tags=["Application"])
async def health():
    return {"status": "ok", "application": "Telecom Churn Analytics",
            "prefect_api": PREFECT_API_URL, "prefect_mode": "Prefect Cloud" if IS_CLOUD else "Prefect server"}


@app.get("/api/v1/results", tags=["Pipeline results"])
async def results():
    """Full result of the latest pipeline run."""
    return read_json("latest.json")


@app.get("/api/v1/results/{section}", tags=["Pipeline results"])
async def result_section(section: str):
    """One section of the latest result: dataset, preprocessing, encoding, binning, eda,
    feature_importance, model or charts."""
    data = read_json("latest.json")
    if section not in data:
        raise HTTPException(status.HTTP_404_NOT_FOUND,
                            f"Unknown section '{section}'. Valid: {sorted(data.keys())}")
    return {section: data[section]}


@app.get("/api/v1/history", tags=["Pipeline results"])
async def run_history(limit: int = Query(20, ge=1, le=50)):
    """Last N runs written by the pipeline (used for monitoring on the dashboard)."""
    history = read_json("run_history.json")
    return history[-limit:][::-1]


@app.post("/api/v1/pipeline/run", status_code=status.HTTP_202_ACCEPTED, tags=["Pipeline results"])
async def trigger_run():
    """Ask Prefect to start an extra run of the deployment right now."""
    _, deployment = await get_flow_and_deployment()
    if not deployment:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE,
                            "Deployment not registered yet - start run_pipeline.py first.")
    run = await prefect("POST", f"deployments/{deployment['id']}/create_flow_run",
                        {"name": "manual-api-run", "tags": ["manual"]})
    return {"message": "Flow run created in Prefect", "flow_run": short_run(run)}


# ---------------------------------------------------------------------------
# Prefect built-in API endpoints
# ---------------------------------------------------------------------------
@app.get("/api/v1/prefect/details", tags=["Prefect built-in API"])
async def prefect_details():
    """Key application details: server version, flow, deployment, schedule,
    latest run, next run and run statistics."""
    try:
        version = await prefect("GET", "admin/version")
    except HTTPException:
        version = "Prefect Cloud" if IS_CLOUD else "unknown"

    flow, deployment = await get_flow_and_deployment()
    if not deployment:
        return {"prefect_version": version, "flow": flow, "deployment": None,
                "message": "Deployment not registered yet - start run_pipeline.py"}

    dep_id = deployment["id"]
    sort_desc = "EXPECTED_START_TIME_DESC"
    latest, upcoming, completed, failed, total = await asyncio.gather(
        prefect("POST", "flow_runs/filter",
                # latest *finished* run - a running one has not reported all its task runs yet
                {"flow_runs": run_filter(dep_id, state_types=["COMPLETED", "FAILED", "CRASHED", "CANCELLED"]),
                 "sort": sort_desc, "limit": 1}),
        prefect("POST", "flow_runs/filter",
                {"flow_runs": run_filter(dep_id, state_types=["SCHEDULED"]),
                 "sort": "EXPECTED_START_TIME_ASC", "limit": 1}),
        prefect("POST", "flow_runs/count", {"flow_runs": run_filter(dep_id, state_types=["COMPLETED"])}),
        prefect("POST", "flow_runs/count", {"flow_runs": run_filter(dep_id, state_types=["FAILED", "CRASHED"])}),
        prefect("POST", "flow_runs/count",
                {"flow_runs": run_filter(dep_id, state_types=["COMPLETED", "FAILED", "CRASHED", "CANCELLED"])}),
    )
    schedule, schedule_active = schedule_text(deployment)

    return {
        "prefect_version": version,
        "prefect_mode": "Prefect Cloud" if IS_CLOUD else "Prefect server",
        "flow": {"id": flow and flow["id"], "name": flow and flow["name"],
                 "created": flow and flow.get("created")},
        "deployment": {
            "id": dep_id,
            "name": deployment["name"],
            "status": deployment.get("status"),
            "paused": deployment.get("paused"),
            "schedule": schedule,
            "schedule_active": schedule_active,
            "tags": deployment.get("tags"),
            "entrypoint": deployment.get("entrypoint"),
            "created": deployment.get("created"),
        },
        "latest_flow_run": short_run(latest[0] if latest else None),
        "next_scheduled_run": short_run(upcoming[0] if upcoming else None),
        "run_statistics": {"finished_runs": total, "completed": completed, "failed": failed,
                           "success_rate_%": round(completed / total * 100, 1) if total else None},
        "prefect_dashboard": prefect_ui_url(),
        "built_in_endpoints_used": [
            "GET  /admin/version",
            "POST /flows/filter",
            "POST /deployments/filter",
            "POST /flow_runs/filter",
            "POST /flow_runs/count",
        ],
    }


@app.get("/api/v1/prefect/flows", tags=["Prefect built-in API"])
async def list_flows():
    flows = await prefect("POST", "flows/filter", {"limit": 20})
    return [{"id": f["id"], "name": f["name"], "created": f.get("created"), "tags": f.get("tags")}
            for f in flows]


@app.get("/api/v1/prefect/deployments", tags=["Prefect built-in API"])
async def list_deployments():
    deployments = await prefect("POST", "deployments/filter", {"limit": 20})
    return [{"id": d["id"], "name": d["name"], "schedule": schedule_text(d)[0],
             "status": d.get("status"), "paused": d.get("paused"), "tags": d.get("tags")}
            for d in deployments]


@app.get("/api/v1/prefect/flow-runs", tags=["Prefect built-in API"])
async def list_flow_runs(limit: int = Query(10, ge=1, le=100)):
    """Most recent flow runs of the scheduled deployment (state, start, end, duration)."""
    _, deployment = await get_flow_and_deployment()
    if not deployment:
        return []
    runs = await prefect("POST", "flow_runs/filter",
                         {"flow_runs": run_filter(deployment["id"], exclude=["SCHEDULED"]),
                          "sort": "EXPECTED_START_TIME_DESC", "limit": limit})
    return [short_run(r) for r in runs]


@app.get("/api/v1/prefect/flow-runs/{flow_run_id}", tags=["Prefect built-in API"])
async def flow_run_detail(flow_run_id: UUID):
    """One flow run with the list of its task runs (pipeline steps)."""
    run = await prefect("GET", f"flow_runs/{flow_run_id}")
    tasks = await prefect("POST", "task_runs/filter",
                          {"task_runs": {"flow_run_id": {"any_": [str(flow_run_id)]}},
                           "sort": "EXPECTED_START_TIME_ASC", "limit": 50})
    return {
        "flow_run": short_run(run),
        "task_runs": [{"name": t["name"], "state": t.get("state_name"),
                       "duration_seconds": t.get("total_run_time"), "start_time": t.get("start_time")}
                      for t in tasks],
    }


@app.get("/api/v1/prefect/logs", tags=["Prefect built-in API"])
async def flow_run_logs(limit: int = Query(100, ge=1, le=200), flow_run_id: UUID | None = None):
    """Activity logs of a flow run (default: latest finished run)."""
    if flow_run_id is None:
        _, deployment = await get_flow_and_deployment()
        if not deployment:
            return []
        runs = await prefect("POST", "flow_runs/filter",
                             {"flow_runs": run_filter(deployment["id"], state_types=["COMPLETED", "FAILED"]),
                              "sort": "EXPECTED_START_TIME_DESC", "limit": 1})
        if not runs:
            return []
        flow_run_id = runs[0]["id"]
    logs = await prefect("POST", "logs/filter",
                         {"logs": {"flow_run_id": {"any_": [str(flow_run_id)]}},
                          "sort": "TIMESTAMP_ASC", "limit": limit})
    levels = {10: "DEBUG", 20: "INFO", 30: "WARNING", 40: "ERROR", 50: "CRITICAL"}
    return [{"timestamp": l["timestamp"], "level": levels.get(l.get("level"), l.get("level")),
             "logger": l.get("name"), "message": l.get("message")} for l in logs]
