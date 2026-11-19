#!/usr/bin/env python3
"""
Script simulasi pengujian distribusi task pada 5-node Edge Mesh
sebelum dan sesudah partisi jaringan.
"""

import json
import os
import subprocess
import time
from collections import Counter

LAB_PREFIX = "clab-edge-mesh-cnp"
NODES = ["node1", "node2", "node3", "node4", "node5"]


def docker_exec(node: str, cmd: list) -> str:
    """Menjalankan perintah di dalam container node tertentu."""
    full_cmd = ["docker", "exec", f"{LAB_PREFIX}-{node}"] + cmd
    return subprocess.check_output(full_cmd, stderr=subprocess.STDOUT, text=True)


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
        "-s",
        "-X",
        "POST",
        "http://127.0.0.1:8000/submit_task",
        "-H",
        "Content-Type: application/json",
        "-d",
        payload,
    ]
    raw = docker_exec(coordinator, cmd)
    return json.loads(raw)


def run_workload(phase_name: str, num_tasks: int = 12) -> list:
    """
    Menjalankan pengiriman sejumlah task dengan prioritas campuran.
    @param phase_name: Nama fase pengujian.
    @param num_tasks: Jumlah task yang dikirimkan.
    @return: List hasil eksekusi tiap task.
    """
    print(f"\n>>> Running CNP Workload ({num_tasks} mixed SOS & STATUS_UPDATE tasks) - {phase_name}")
    print(
        f"{'Task ID':<12} | {'Source/Coord':<12} | {'Priority':<13} | {'Winner':<8} | "
        f"{'QoS Score':<9} | {'Consensus':<10} | {'E2E Lat':<10} | {'Reachable Bidders'}"
    )
    print("-" * 110)

    records = []
    for i in range(1, num_tasks + 1):
        coordinator = "node1" if i % 2 == 1 else "node4"
        priority = "SOS" if i % 3 != 0 else "STATUS_UPDATE"
        task_id = f"{phase_name[:2].upper()}-T{i:02d}"

        try:
            res = submit_task_to_coordinator(coordinator, task_id, priority)
            bidders_str = ",".join(res.get("reachable_bidders", []))
            print(
                f"{task_id:<12} | {coordinator:<12} | {priority:<13} | {res['assigned_node']:<8} | "
                f"{res['winning_qos_score']:<9.2f} | {res['consensus_ms']:>7.1f} ms | "
                f"{res['e2e_latency_ms']:>7.1f} ms | [{bidders_str}]"
            )
            res["success"] = True
            records.append(res)
        except Exception as e:
            print(f"{task_id:<12} | {coordinator:<12} | {priority:<13} | FAILED ({e})")
            records.append({"task_id": task_id, "coordinator": coordinator, "priority": priority, "success": False})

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
    """Menjalankan simulasi penuh mulai dari kondisi 5-node utuh hingga terpartisi menjadi 2 kelompok."""
    print("Waiting 4s for BATMAN-adv OGM convergence and Edge Agents to warm up...")
    time.sleep(4)

    subprocess.run(["bash", "scripts/partition.sh", "heal"], check=False)

    print_mesh_status("PHASE 1: UNIFIED 5-NODE EDGE MESH (node1..node5)")
    phase1_records = run_workload("Phase1_Unified", num_tasks=12)
    summarize_phase("Phase 1 (Unified 5-Node Mesh)", phase1_records)

    print("\n" + "#" * 80)
    subprocess.run(["bash", "scripts/partition.sh", "partition"], check=True)
    print("#" * 80)

    print_mesh_status("PHASE 2: PARTITIONED EDGE MESH (Cluster 1: node1..3 | Cluster 2: node4..5)")
    phase2_records = run_workload("Phase2_Partitioned", num_tasks=12)
    summarize_phase("Phase 2 (Partitioned 2-Cluster Mesh)", phase2_records)

    os.makedirs("results", exist_ok=True)
    report_path = os.path.join("results", "telemetry_report.json")
    with open(report_path, "w") as f:
        json.dump({"phase1_unified": phase1_records, "phase2_partitioned": phase2_records}, f, indent=2)
    print(f"\nFull JSON telemetry saved to: {report_path}")


if __name__ == "__main__":
    main()
