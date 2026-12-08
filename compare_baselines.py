#!/usr/bin/env python3
import argparse
import json
import math
import platform
import random
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from simulate import NODES, describe_error, docker_exec, probe_mesh_state, probe_nodes, validate_task_response, wait_for_condition

MODES = ("cnp", "greedy_local", "plain_batman", "centralized_k3s")
CENTRAL_URL = "http://k3d-edge-baseline-server-0:8000"
BATMAN_SERVICE_NODE = "node5"


def validate_response(mode: str, response: dict, task: dict, source: str) -> str:
    if not isinstance(response, dict):
        raise ValueError("response is not an object")
    if mode == "cnp":
        validate_task_response(response, task["task_id"], task["priority"], source)
        return response["assigned_node"]
    if mode == "centralized_k3s":
        if response.get("baseline") != mode or response.get("source_node") != source:
            raise ValueError("central master identity mismatch")
        execution = response.get("execution")
        if not isinstance(execution, dict):
            raise ValueError("central execution missing")
    else:
        execution = response
    if execution.get("task_id") != task["task_id"] or execution.get("priority") != task["priority"]:
        raise ValueError("task identity mismatch")
    executor = execution.get("assigned_node")
    if executor not in NODES or (mode == "greedy_local" and executor != source) or (mode == "plain_batman" and executor != BATMAN_SERVICE_NODE):
        raise ValueError("executor identity mismatch")
    output = execution.get("output")
    if not isinstance(output, dict) or output.get("status") != "COMPLETED":
        raise ValueError("execution is not COMPLETED")
    if mode == "centralized_k3s" and response.get("assigned_node") != executor:
        raise ValueError("master and executor disagree")
    return executor


def submit(mode: str, source: str, task: dict, central_url: str) -> dict:
    if mode == "cnp":
        url = "http://127.0.0.1:8000/submit_task"
    elif mode == "greedy_local":
        url = "http://127.0.0.1:8000/baseline/execute_local"
    elif mode == "plain_batman":
        url = "http://10.10.0.5:8000/baseline/execute_local"
    else:
        url = f"{central_url}/submit_task"
        task = {**task, "source_node": source}
    raw = docker_exec(source, [
        "curl", "--noproxy", "*", "-sS", "--fail-with-body", "--max-time", "25",
        "-H", "Content-Type: application/json", "-d", json.dumps(task), url,
    ], timeout_s=30)
    return json.loads(raw)


def percentile(values: list[float], pct: int) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[math.ceil(pct / 100 * len(ordered)) - 1], 2)


def summarize(records: list[dict]) -> dict:
    result = {}
    for phase in ("unified", "partitioned"):
        for mode in MODES:
            rows = [row for row in records if row["phase"] == phase and row["mode"] == mode]
            if not rows:
                continue
            good = [row for row in rows if row["success"]]
            latencies = [row["observed_latency_ms"] for row in good]
            result[f"{phase}/{mode}"] = {
                "submitted": len(rows), "completed": len(good),
                "completion_pct": round(100 * len(good) / len(rows), 2),
                "mean_latency_ms": round(sum(latencies) / len(latencies), 2) if latencies else None,
                "p50_latency_ms": percentile(latencies, 50),
                "p95_latency_ms": percentile(latencies, 95),
                "p99_latency_ms": percentile(latencies, 99) if len(latencies) >= 100 else None,
                "p99_note": "requires at least 100 successful samples" if len(latencies) < 100 else None,
            }
    return result


def run_phase(phase: str, run_id: str, workload: list[dict], modes: tuple[str, ...], central_url: str) -> list[dict]:
    records = []
    for index, item in enumerate(workload, start=1):
        ordered_modes = modes[index % len(modes):] + modes[:index % len(modes)]
        for mode in ordered_modes:
            task = {
                "task_id": f"{run_id}-{phase}-{mode}-{index:03d}",
                "priority": item["priority"], "payload": item["payload"],
                "complexity": item["complexity"],
            }
            source = item["source_node"]
            row = {"phase": phase, "mode": mode, "source_node": source,
                   "task_id": task["task_id"], "priority": task["priority"], "success": False}
            started = time.monotonic()
            try:
                response = submit(mode, source, task, central_url)
                executor = validate_response(mode, response, task, source)
                row.update(success=True, assigned_node=executor, response=response)
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                row["error"] = describe_error(exc)
            row["observed_latency_ms"] = round((time.monotonic() - started) * 1000, 2)
            records.append(row)
            print(f"{phase:11} {mode:16} {source:5} {task['task_id']} "
                  f"{'OK ' + row['assigned_node'] if row['success'] else 'FAILED: ' + row['error'][:100]}")
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks-per-phase", type=int, default=12)
    parser.add_argument("--seed", type=int, default=10)
    parser.add_argument("--complexity", type=float, default=0.1)
    parser.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    parser.add_argument("--central-url", default=CENTRAL_URL)
    args = parser.parse_args()
    if args.tasks_per_phase < 1 or not math.isfinite(args.complexity) or args.complexity < 0:
        parser.error("tasks-per-phase must be positive and complexity finite/non-negative")
    modes = tuple(dict.fromkeys(args.modes))
    run_id = uuid.uuid4().hex[:12]
    rng = random.Random(args.seed)
    workload = [{"source_node": rng.choice(("node1", "node4")),
                 "priority": rng.choices(("SOS", "STATUS_UPDATE"), weights=(2, 1))[0],
                 "payload": f"synthetic event {index}", "complexity": args.complexity}
                for index in range(1, args.tasks_per_phase + 1)]

    if "centralized_k3s" in modes:
        try:
            raw = docker_exec("node1", ["curl", "-fsS", "--max-time", "3", f"{args.central_url}/health"], 5)
            health = json.loads(raw)
        except (OSError, subprocess.SubprocessError, ValueError):
            parser.error(
                "centralized K3s master is unavailable; install k3d and run "
                "'bash scripts/deploy_k3s_baseline.sh', or select "
                "'--modes cnp greedy_local plain_batman'"
            )
        if not isinstance(health, dict) or health.get("baseline") != "centralized_k3s" or not health.get("gateway_configured"):
            parser.error("centralized K3s master is not ready; check 'bash scripts/deploy_k3s_baseline.sh'")

    subprocess.run(["bash", "scripts/partition.sh", "heal"], check=True)
    wait_for_condition("all nine node APIs and bat0", probe_nodes)
    wait_for_condition("unified mesh", lambda: probe_mesh_state(False))

    records = run_phase("unified", run_id, workload, modes, args.central_url)
    try:
        subprocess.run(["bash", "scripts/partition.sh", "partition"], check=True)
        wait_for_condition("partitioned mesh", lambda: probe_mesh_state(True), consecutive=3)
        records.extend(run_phase("partitioned", run_id, workload, modes, args.central_url))
    finally:
        subprocess.run(["bash", "scripts/partition.sh", "heal"], check=True)
        wait_for_condition("healed mesh", lambda: probe_mesh_state(False))

    try:
        git_commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    except (OSError, subprocess.SubprocessError):
        git_commit = None
    report = {
        "metadata": {"run_id": run_id, "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                     "git_commit": git_commit, "kernel": platform.release(),
                     "topology": "topology.clab.yml", "node_count": 9,
                     "seed": args.seed, "complexity_s": args.complexity,
                     "tasks_per_phase_per_mode": args.tasks_per_phase,
                     "modes": modes, "central_url": args.central_url,
                     "plain_batman_service_node": BATMAN_SERVICE_NODE,
                     "note": "synthetic workload; host-observed latency includes docker exec and HTTP"},
        "workload": workload, "summary": summarize(records), "records": records,
    }
    report_dir = Path("results")
    report_dir.mkdir(exist_ok=True)
    report_path = report_dir / f"baseline_comparison_{run_id}.json"
    with report_path.open("x", encoding="utf-8") as file:
        json.dump(report, file, indent=2)
    print(json.dumps(report["summary"], indent=2))
    print(f"Report saved to {report_path}")


if __name__ == "__main__":
    main()
