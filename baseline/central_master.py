import asyncio
import json
import os
import time
import urllib.error
import urllib.request
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from baseline.policy import NODES, choose_executor
from agent.validation import validate_task


GATEWAY_URL = os.getenv("GATEWAY_URL", "").rstrip("/")
app = FastAPI(title="Centralized K3s Edge Master Baseline")


class CentralTask(BaseModel):
    task_id: str
    source_node: str
    priority: str = "SOS"
    payload: Any = "Emergency sensor reading"
    complexity: float = 0.2
    qos_weights: Optional[Dict[str, float]] = None


def _relay(target_node: str, action: str, task: Optional[dict] = None) -> dict:
    payload = json.dumps({"target_node": target_node, "action": action, "task": task}).encode("utf-8")
    request = urllib.request.Request(
        f"{GATEWAY_URL}/baseline/relay",
        data=payload,
        headers={"Content-Type": "application/json"},
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=15 if action == "execute" else 3) as response:
        return json.load(response)


async def relay(target_node: str, action: str, task: Optional[dict] = None) -> dict:
    return await asyncio.to_thread(_relay, target_node, action, task)


@app.get("/health")
async def health():
    return {"baseline": "centralized_k3s", "gateway_configured": bool(GATEWAY_URL)}


@app.post("/submit_task")
async def submit_task(req: CentralTask):
    if not GATEWAY_URL:
        raise HTTPException(status_code=503, detail="GATEWAY_URL is not configured")
    if req.source_node not in NODES:
        raise HTTPException(status_code=422, detail="unknown source node")
    try:
        task = validate_task(req.dict(exclude_none=True, exclude={"source_node"}))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    started = time.monotonic()
    try:
        source_status = await relay(req.source_node, "status")
        if source_status.get("node_id") != req.source_node:
            raise ValueError("source identity mismatch")
    except (OSError, ValueError, urllib.error.HTTPError) as exc:
        raise HTTPException(status_code=503, detail=f"source unreachable from central master: {exc}") from exc

    observations = await asyncio.gather(
        *(relay(node, "status") for node in NODES), return_exceptions=True
    )
    statuses = [value for node, value in zip(NODES, observations)
                if isinstance(value, dict) and value.get("node_id") == node]
    try:
        winner = choose_executor(statuses)
    except ValueError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    decision_ms = round((time.monotonic() - started) * 1000, 2)
    try:
        execution = await relay(winner["node_id"], "execute", task)
    except (OSError, ValueError, urllib.error.HTTPError) as exc:
        raise HTTPException(status_code=503, detail=f"executor unreachable after selection: {exc}") from exc
    if (
        execution.get("task_id") != req.task_id
        or execution.get("assigned_node") != winner["node_id"]
        or execution.get("output", {}).get("status") != "COMPLETED"
    ):
        raise HTTPException(status_code=503, detail="invalid executor result")
    return {
        "baseline": "centralized_k3s",
        "task_id": req.task_id,
        "priority": req.priority,
        "source_node": req.source_node,
        "assigned_node": winner["node_id"],
        "decision_latency_ms": decision_ms,
        "e2e_latency_ms": round((time.monotonic() - started) * 1000, 2),
        "reachable_candidates": [status["node_id"] for status in statuses],
        "execution": execution,
    }
