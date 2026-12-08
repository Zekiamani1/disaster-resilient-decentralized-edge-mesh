import asyncio
import json
import os
import time
import urllib.error
import urllib.request
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from agent.mesh import Mesh, QoSWeights

NODE_ID = os.getenv("NODE_ID", "node1")
MESH_IP = os.getenv("MESH_IP", "10.10.0.1")
BROADCAST_IP = os.getenv("BROADCAST_IP", "10.10.0.255")
CNP_UDP_PORT = int(os.getenv("CNP_UDP_PORT", "9999"))
MESH_IFACE = os.getenv("MESH_IFACE", "bat0")
BASE_CPU_LOAD = float(os.getenv("BASE_CPU_LOAD", "15.0"))
BASELINE_GATEWAY = os.getenv("BASELINE_GATEWAY", "0") == "1"


class TaskRequest(BaseModel):
    """
    Payload permintaan pengiriman task baru.
    @param task_id: ID unik task.
    @param priority: Kategori prioritas (contoh: 'SOS', 'STATUS_UPDATE').
    @param payload: Data/beban yang akan diproses.
    @param complexity: Estimasi beban waktu eksekusi (detik).
    @param qos_weights: Opsional override bobot QoS {'latency', 'reliability', 'compute'}.
    """

    task_id: str
    priority: str = "SOS"
    payload: Any = "Emergency sensor reading"
    complexity: float = 0.2
    qos_weights: Optional[Dict[str, float]] = None


class RelayRequest(BaseModel):
    target_node: str
    action: str
    task: Optional[TaskRequest] = None


async def process_task(task_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Memproses data task saat node ini ditunjuk sebagai pelaksana.
    @param task_data: Dictionary data task.
    @return: Dictionary hasil pemrosesan.
    """
    start_ts = time.time()
    complexity = float(task_data.get("complexity", 0.2))
    await asyncio.sleep(complexity)
    exec_ms = round((time.time() - start_ts) * 1000.0, 2)
    return {
        "status": "COMPLETED",
        "processed_payload": task_data.get("payload", ""),
        "exec_duration_ms": exec_ms,
    }


PRIORITY_PROFILES = {
    "SOS": QoSWeights(latency=0.45, reliability=0.35, compute=0.20),
    "STATUS_UPDATE": QoSWeights(latency=0.15, reliability=0.20, compute=0.65),
}

mesh = Mesh(
    node_id=NODE_ID,
    mesh_ip=MESH_IP,
    broadcast_ip=BROADCAST_IP,
    udp_port=CNP_UDP_PORT,
    mesh_iface=MESH_IFACE,
    base_cpu_load=BASE_CPU_LOAD,
    priority_profiles=PRIORITY_PROFILES,
    default_weights=QoSWeights(latency=0.33, reliability=0.33, compute=0.34),
    task_handler=process_task,
)

app = FastAPI(title=f"Edge Node Service ({NODE_ID})")


@app.on_event("startup")
async def on_startup():
    await mesh.start()


@app.get("/status")
async def get_status():
    """Mengambil status node dan jaringan mesh."""
    return mesh.get_status()


@app.post("/submit_task")
async def submit_task(req: TaskRequest):
    """Mengirimkan task baru untuk didistribusikan dan diproses di jaringan mesh."""
    try:
        return await mesh.distribute_task(req.dict(exclude_none=True))
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.post("/baseline/execute_local")
async def execute_local(req: TaskRequest):
    """Greedy baseline worker: execute on the receiving node without CNP."""
    started = time.monotonic()
    mesh.active_tasks += 1
    mesh.recent_load_bonus = min(65.0, mesh.recent_load_bonus + 16.0)
    mesh.last_decay_ts = time.time()
    try:
        output = await process_task(req.dict(exclude_none=True))
        mesh.completed_tasks += 1
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    finally:
        mesh.active_tasks = max(0, mesh.active_tasks - 1)
    return {
        "task_id": req.task_id,
        "priority": req.priority,
        "assigned_node": NODE_ID,
        "output": output,
        "execution_latency_ms": round((time.monotonic() - started) * 1000, 2),
    }


def _relay_over_mesh(target_node: str, action: str, task: Optional[dict]) -> dict:
    target_ip = f"10.10.0.{target_node.removeprefix('node')}"
    if action == "status":
        request = urllib.request.Request(f"http://{target_ip}:8000/status")
        timeout = 2
    else:
        request = urllib.request.Request(
            f"http://{target_ip}:8000/baseline/execute_local",
            data=json.dumps(task).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        timeout = 12
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=timeout) as response:
        return json.load(response)


@app.post("/baseline/relay")
async def baseline_relay(req: RelayRequest):
    """Node1 gateway: send baseline probes and work over bat0 only."""
    if not BASELINE_GATEWAY:
        raise HTTPException(status_code=403, detail="baseline gateway disabled on this node")
    if req.target_node not in {f"node{index}" for index in range(1, 10)}:
        raise HTTPException(status_code=422, detail="unknown target node")
    if req.action not in {"status", "execute"} or (req.action == "execute" and req.task is None):
        raise HTTPException(status_code=422, detail="invalid relay action or missing task")
    try:
        return await asyncio.to_thread(
            _relay_over_mesh,
            req.target_node,
            req.action,
            req.task.dict(exclude_none=True) if req.task else None,
        )
    except (OSError, ValueError, urllib.error.HTTPError) as exc:
        raise HTTPException(status_code=503, detail=f"mesh relay to {req.target_node} failed: {exc}") from exc
