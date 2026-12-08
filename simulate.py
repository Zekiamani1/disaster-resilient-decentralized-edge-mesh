#!/usr/bin/env python3
"""
Script simulasi pengujian distribusi task pada 9-node Edge Mesh
sebelum dan sesudah partisi jaringan.
"""

import json
import math
import os
import subprocess
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Callable

LAB_PREFIX = "clab-edge-mesh-cnp"
CLUSTER_1 = ("node1", "node2", "node3", "node6", "node7")
CLUSTER_2 = ("node4", "node5", "node8", "node9")
NODES = [f"node{index}" for index in range(1, 10)]
MESH_IPS = {node: f"10.10.0.{index}" for index, node in enumerate(NODES, start=1)}
INTRA_CLUSTER_CHECKS = tuple(
    (cluster[0], node) for cluster in (CLUSTER_1, CLUSTER_2) for node in cluster[1:]
)
CROSS_CLUSTER_CHECKS = (("node1", "node4"), ("node4", "node1"), ("node7", "node9"), ("node9", "node7"))
LINK_CHECKS = INTRA_CLUSTER_CHECKS + CROSS_CLUSTER_CHECKS


def describe_error(exc: Exception) -> str:
    detail = str(exc)
    if isinstance(exc, subprocess.CalledProcessError) and exc.output:
        detail += f": {str(exc.output).strip()[:300]}"
    return detail


def docker_exec(node: str, cmd: list[str], timeout_s: int = 20) -> str:
    """Menjalankan perintah di dalam container node tertentu."""
    docker_cmd = ["sudo", "docker"] if os.getenv("EDGE_DOCKER_SUDO") == "1" else ["docker"]
    full_cmd = docker_cmd + ["exec", f"{LAB_PREFIX}-{node}"] + cmd
    return subprocess.check_output(full_cmd, stderr=subprocess.STDOUT, text=True, timeout=timeout_s)


def wait_for_condition(label: str, probe: Callable[[], tuple[bool, str]], timeout_s: float = 45.0, consecutive: int = 1) -> None:
    """Poll a lab condition until it holds or report the last observed failure."""
    deadline = time.monotonic() + timeout_s
    matches = 0
    detail = "no observation"
    while True:
        ready, detail = probe()
        matches = matches + 1 if ready else 0
        if matches >= consecutive:
            print(f">>> {label}: ready")
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{label} not ready after {timeout_s:.0f}s: {detail}")
        time.sleep(1)


def probe_nodes() -> tuple[bool, str]:
    """Check each agent API and the assigned bat0 address."""
    failures = []
    for node in NODES:
        try:
            raw = docker_exec(node, ["curl", "-fsS", "--max-time", "2", "http://127.0.0.1:8000/status"], timeout_s=4)
            status = json.loads(raw)
            if not isinstance(status, dict):
                raise ValueError("status is not a JSON object")
            if status.get("node_id") != node or status.get("mesh_ip") != MESH_IPS[node]:
                raise ValueError("status identity does not match topology")
            address = docker_exec(node, ["ip", "-o", "-4", "addr", "show", "dev", "bat0"], timeout_s=4)
            if f"{MESH_IPS[node]}/24" not in address:
                raise ValueError("bat0 address missing")
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            failures.append(f"{node}: {describe_error(exc)}")
    return not failures, "; ".join(failures) if failures else f"all {len(NODES)} agents and bat0 addresses respond"


def ping_reachable(source: str, target: str) -> bool:
    try:
        docker_exec(source, ["ping", "-n", "-c", "2", "-i", "0.2", "-W", "1", MESH_IPS[target]], timeout_s=4)
        return True
    except (OSError, subprocess.SubprocessError):
        return False


def probe_mesh_state(partitioned: bool) -> tuple[bool, str]:
    """Check intra-cluster service and reachability in both cross-cluster directions."""
    observed = {(source, target): ping_reachable(source, target) for source, target in LINK_CHECKS}
    expected = (True,) * len(INTRA_CLUSTER_CHECKS) + (not partitioned,) * len(CROSS_CLUSTER_CHECKS)
    ready = all(observed[link] == value for link, value in zip(LINK_CHECKS, expected))
    detail = ", ".join(f"{source}->{target}={'up' if observed[source, target] else 'down'}" for source, target in LINK_CHECKS)
    return ready, detail


def print_mesh_status(phase_title: str):
    """Menampilkan tabel routing batman-adv dari perwakilan kedua cluster."""
    print("\n" + "=" * 80)
    print(f" {phase_title}")
    print("=" * 80)
    for node in ["node1", "node4"]:
        print(f"\n--- [{node}] BATMAN-adv Originator Table (batctl meshif bat0 o) ---")
        try:
            out = docker_exec(node, ["batctl", "meshif", "bat0", "o"])
            print(out.strip())
        except Exception as e:
            print(f"Error reading batctl on {node}: {e}")


def submit_task_to_coordinator(coordinator: str, task_id: str, priority: str, complexity: float = 0.25) -> dict:
    """
    Mengirimkan task ke endpoint publik `/submit_task` pada node Coordinator.
    @param coordinator: Nama node Coordinator terdekat (contoh: 'node1' atau 'node4').
    @param task_id: ID unik task.
    @param priority: Kategori prioritas task ('SOS' atau 'STATUS_UPDATE').
    @param complexity: Durasi simulasi beban kerja (detik).
    @return: Response JSON hasil distribusi dan eksekusi task.
    """
    payload = json.dumps(
        {
            "task_id": task_id,
            "priority": priority,
            "payload": f"{priority} event near {coordinator}",
            "complexity": complexity,
        }
    )
    cmd = [
        "curl",
        "-fsS",
        "--max-time",
        "15",
        "-X",
        "POST",
        "http://127.0.0.1:8000/submit_task",
        "-H",
        "Content-Type: application/json",
        "-d",
        payload,
    ]
    raw = docker_exec(coordinator, cmd, timeout_s=18)
    return json.loads(raw)


def validate_task_response(res: dict, task_id: str, priority: str, coordinator: str) -> None:
    """Reject malformed or unsuccessful task results before counting completion."""
    if not isinstance(res, dict):
        raise ValueError("response is not an object")
    execution = res.get("execution")
    if not isinstance(execution, dict):
        raise ValueError("execution result is missing")
    output = execution.get("output")
    if not isinstance(output, dict) or output.get("status") != "COMPLETED":
        raise ValueError("execution status is not COMPLETED")
    auction_id = res.get("auction_id")
    if not isinstance(auction_id, str) or not auction_id:
        raise ValueError("auction_id is missing")
    for actual, expected, field in (
        (res.get("task_id"), task_id, "task_id"),
        (res.get("priority"), priority, "priority"),
        (res.get("coordinator"), coordinator, "coordinator"),
        (execution.get("type"), "RESULT", "execution.type"),
        (execution.get("auction_id"), auction_id, "execution.auction_id"),
        (execution.get("task_id"), task_id, "execution.task_id"),
        (execution.get("coordinator_id"), coordinator, "execution.coordinator_id"),
        (execution.get("executed_by"), res.get("assigned_node"), "execution.executed_by"),
    ):
        if actual != expected:
            raise ValueError(f"{field} mismatch: {actual!r} != {expected!r}")
    if res.get("assigned_node") not in NODES:
        raise ValueError("assigned_node is not a known node")
    for field in ("winning_qos_score", "consensus_ms", "e2e_latency_ms"):
        value = res.get(field)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise ValueError(f"{field} is not a finite non-negative number")
    if not isinstance(res.get("reachable_bidders"), list):
        raise ValueError("reachable_bidders is missing")


def run_workload(phase_name: str, run_id: str, phase_id: str, num_tasks: int = 12) -> list[dict]:
    """
    Menjalankan pengiriman sejumlah task dengan prioritas campuran.
    @param phase_name: Nama fase pengujian.
    @param num_tasks: Jumlah task yang dikirimkan.
    @return: List hasil eksekusi tiap task.
    """
    print(f"\n>>> Running CNP Workload ({num_tasks} mixed SOS & STATUS_UPDATE tasks) - {phase_name}")
    print(
        f"{'Task ID':<31} | {'Source/Coord':<12} | {'Priority':<13} | {'Winner':<8} | "
        f"{'QoS Score':<9} | {'Consensus':<10} | {'E2E Lat':<10} | {'Reachable Bidders'}"
    )
    print("-" * 130)

    records = []
    for i in range(1, num_tasks + 1):
        coordinator = "node1" if i % 2 == 1 else "node4"
        priority = "SOS" if i % 3 != 0 else "STATUS_UPDATE"
        task_id = f"{run_id}-{phase_id}-T{i:02d}"

        try:
            res = submit_task_to_coordinator(coordinator, task_id, priority)
            validate_task_response(res, task_id, priority, coordinator)
            bidders_str = ",".join(res.get("reachable_bidders", []))
            print(
                f"{task_id:<31} | {coordinator:<12} | {priority:<13} | {res['assigned_node']:<8} | "
                f"{res['winning_qos_score']:<9.2f} | {res['consensus_ms']:>7.1f} ms | "
                f"{res['e2e_latency_ms']:>7.1f} ms | [{bidders_str}]"
            )
            res["success"] = True
            records.append(res)
        except Exception as e:
            error = describe_error(e)
            print(f"{task_id:<31} | {coordinator:<12} | {priority:<13} | FAILED ({error})")
            records.append({"task_id": task_id, "coordinator": coordinator, "priority": priority, "success": False, "error": error})

        time.sleep(0.15)

    return records


def summarize_phase(phase_name: str, records: list):
    """Menampilkan ringkasan metrik telemetri untuk satu fase pengujian."""
    total = len(records)
    succeeded = [r for r in records if r.get("success")]
    completion_ratio = (len(succeeded) / total * 100.0) if total else 0.0
    avg_consensus = sum(r["consensus_ms"] for r in succeeded) / len(succeeded) if succeeded else 0.0
    avg_e2e = sum(r["e2e_latency_ms"] for r in succeeded) / len(succeeded) if succeeded else 0.0

    by_coord = {"node1": Counter(), "node4": Counter()}
    for r in succeeded:
        by_coord[r["coordinator"]][r["assigned_node"]] += 1

    print(f"\n--- Telemetry Summary: {phase_name} ---")
    print(f"  Completion Ratio : {len(succeeded)}/{total} ({completion_ratio:.1f}%)")
    print(f"  Avg Consensus    : {avg_consensus:.2f} ms")
    print(f"  Avg E2E Latency  : {avg_e2e:.2f} ms")
    print(f"  Tasks from node1 (Cluster 1 Coordinator) assigned to: {dict(by_coord['node1'])}")
    print(f"  Tasks from node4 (Cluster 2 Coordinator) assigned to: {dict(by_coord['node4'])}")


def main():
    """Menjalankan simulasi penuh mulai dari kondisi 9-node utuh hingga terpartisi menjadi 2 kelompok."""
    run_id = uuid.uuid4().hex[:12]
    subprocess.run(["bash", "scripts/partition.sh", "heal"], check=True)
    wait_for_condition("all node APIs and bat0 interfaces", probe_nodes)
    wait_for_condition("unified mesh", lambda: probe_mesh_state(partitioned=False))

    print_mesh_status("PHASE 1: UNIFIED 9-NODE EDGE MESH (node1..node9)")
    phase1_records = run_workload("Phase1_Unified", run_id, "U", num_tasks=12)
    summarize_phase("Phase 1 (Unified 9-Node Mesh)", phase1_records)

    print("\n" + "#" * 80)
    try:
        subprocess.run(["bash", "scripts/partition.sh", "partition"], check=True)
        wait_for_condition("partitioned mesh", lambda: probe_mesh_state(partitioned=True), consecutive=3)
        print("#" * 80)

        print_mesh_status("PHASE 2: PARTITIONED EDGE MESH (Cluster 1: node1,2,3,6,7 | Cluster 2: node4,5,8,9)")
        phase2_records = run_workload("Phase2_Partitioned", run_id, "P", num_tasks=12)
        summarize_phase("Phase 2 (Partitioned 2-Cluster Mesh)", phase2_records)
    finally:
        subprocess.run(["bash", "scripts/partition.sh", "heal"], check=True)
        wait_for_condition("healed mesh", lambda: probe_mesh_state(partitioned=False))

    report_dir = Path("results")
    report_dir.mkdir(exist_ok=True)
    report_path = report_dir / f"telemetry_report_{run_id}.json"
    with report_path.open("x", encoding="utf-8") as f:
        json.dump({"phase1_unified": phase1_records, "phase2_partitioned": phase2_records}, f, indent=2)
    print(f"\nFull JSON telemetry saved to: {report_path}")


if __name__ == "__main__":
    main()
