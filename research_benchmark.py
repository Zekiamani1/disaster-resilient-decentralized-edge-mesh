#!/usr/bin/env python3
import argparse
import hashlib
import json
import math
import platform
import random
import re
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from compare_baselines import CENTRAL_URL, MODES, run_phase
from agent.voice_probe import nearest_rank
from experiments.scenarios import SCENARIOS, apply, probe, restore
from experiments.stats import summarize
from simulate import NODES, docker_exec, probe_nodes, wait_for_condition


def signaling_snapshot() -> dict:
    """Read cumulative application-level UDP counters from all nine agents."""
    snapshot = {}
    for node in NODES:
        raw = docker_exec(node, ["curl", "-fsS", "--max-time", "3", "http://127.0.0.1:8000/status"], 5)
        status = json.loads(raw)
        if status.get("node_id") != node:
            raise ValueError(f"status identity mismatch for {node}")
        snapshot[node] = status["signaling_overhead"]
    return snapshot


def batman_snapshot() -> dict:
    """Read BATMAN management transmission counters, if this kernel exports them."""
    result = {}
    for node in NODES:
        try:
            raw = docker_exec(node, ["batctl", "meshif", "bat0", "statistics"], 5)
            values = {name: int(value) for name, value in re.findall(r"(?m)^\s*(mgmt_tx(?:_bytes)?):\s*(\d+)\s*$", raw)}
            result[node] = values if {"mgmt_tx", "mgmt_tx_bytes"} <= values.keys() else None
        except (OSError, subprocess.SubprocessError):
            result[node] = None
    return result


def batman_delta(before: dict, after: dict) -> dict:
    if any(before.get(node) is None or after.get(node) is None for node in NODES):
        return {"status": "unavailable", "reason": "BATMAN management counters absent on at least one node"}
    return {"status": "measured", "packets": sum(after[node]["mgmt_tx"] - before[node]["mgmt_tx"] for node in NODES),
            "bytes": sum(after[node]["mgmt_tx_bytes"] - before[node]["mgmt_tx_bytes"] for node in NODES),
            "note": "interval totals include background BATMAN originator/control traffic"}


def signaling_delta(before: dict, after: dict) -> dict:
    result = {"packets": {}, "bytes": {}}
    for unit in result:
        keys = {key for node in NODES for key in before[node][unit] | after[node][unit]}
        result[unit] = {key: sum(after[node][unit].get(key, 0) - before[node][unit].get(key, 0) for node in NODES)
                        for key in sorted(keys)}
    return result


def coordination_per_task(delta: dict, task_count: int) -> dict:
    """Count transmitted CNP packets once, excluding heartbeat and receive copies."""
    types = ("CFP", "PROPOSE", "AWARD", "RESULT")
    return {unit: round(sum(delta[unit].get(f"sent/{kind}", 0) for kind in types) / task_count, 2)
            for unit in ("packets", "bytes")}


def alert_probe(count: int) -> dict:
    """Send distinct node4-to-node5 emergency alerts and count confirmed receipts."""
    ids = []
    for index in range(count):
        raw = docker_exec("node4", ["curl", "-fsS", "--max-time", "3",
            "-H", "Content-Type: application/json",
            "-d", json.dumps({"message": f"benchmark alert {index}", "target_node": "node5"}),
            "http://127.0.0.1:8000/emergency/alert"], 5)
        ids.append(json.loads(raw)["alert_id"])
    time.sleep(1)
    raw = docker_exec("node5", ["curl", "-fsS", "--max-time", "3",
        "http://127.0.0.1:8000/emergency/alerts"], 5)
    received = {row["alert_id"] for row in json.loads(raw)["alerts"]}
    confirmed = len(received.intersection(ids))
    return {"sent": count, "received": confirmed,
            "delivery_pct": round(100 * confirmed / count, 2)}


def collect_voice_probe(future, session_id: int, count: int) -> dict:
    """Read receiver data through Docker when the sender cannot query over the mesh."""
    try:
        return json.loads(future.result())
    except subprocess.CalledProcessError as exc:
        output = exc.output or ""
        if "voice_probe.py" not in output or "with opener.open(" not in output:
            return {"error": f"{type(exc).__name__}: {exc}", "sent": None, "received": None}
        try:
            raw = docker_exec("node5", ["curl", "-fsS", "--max-time", "3",
                f"http://127.0.0.1:8000/voice/frames?session_id={session_id}"], 5)
            rows = json.loads(raw)["frames"]
            seen = {row["sequence"]: row for row in rows if 0 <= row["sequence"] < count}
            latencies = [row["probe_latency_ms"] for row in seen.values() if "probe_latency_ms" in row]
            return {"target_ip": "10.10.0.5", "session_id": session_id, "sent": count,
                    "received": len(seen), "packet_loss_pct": round(100 * (count - len(seen)) / count, 2),
                    "p50_packet_latency_ms": nearest_rank(latencies, 50),
                    "p95_packet_latency_ms": nearest_rank(latencies, 95),
                    "p99_packet_latency_ms": nearest_rank(latencies, 99) if len(latencies) >= 100 else None,
                    "p99_note": "requires >=100 received packets" if len(latencies) < 100 else None,
                    "observation_path": "receiver API via Docker management"}
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as read_exc:
            return {"error": f"receiver observation failed: {type(read_exc).__name__}: {read_exc}",
                    "sent": count, "received": None}
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return {"error": f"{type(exc).__name__}: {exc}", "sent": None, "received": None}


def save(report_path: Path, report: dict) -> None:
    """Checkpoint each completed case without touching prior run files."""
    with report_path.open("w", encoding="utf-8") as file:
        json.dump(report, file, indent=2)


def aggregate_cases(cases: list[dict], seed: int) -> dict:
    groups = {}
    for case in cases:
        for mode, details in case["modes"].items():
            key = (case["scenario"], case["loss_pct"], mode)
            groups.setdefault(key, []).extend(details["records"])
    return {f"{scenario}/{loss:g}%/{mode}": summarize(rows, seed)
            for (scenario, loss, mode), rows in sorted(groups.items())}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks-per-case", type=int, default=100)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--seed", type=int, default=10)
    parser.add_argument("--complexity", type=float, default=0.1)
    parser.add_argument("--voice-count", type=int, default=200)
    parser.add_argument("--alerts-per-case", type=int, default=10)
    parser.add_argument("--loss", type=float, nargs="+", default=[2, 5, 15, 25])
    parser.add_argument("--scenarios", nargs="+", choices=tuple(SCENARIOS),
                        default=["one_bridge", "split", "isolate_node1", "isolate_node4"])
    parser.add_argument("--modes", nargs="+", choices=MODES, default=list(MODES))
    parser.add_argument("--central-url", default=CENTRAL_URL)
    args = parser.parse_args()
    if args.tasks_per_case < 1 or args.repeats < 1 or not math.isfinite(args.complexity) or not 0 <= args.complexity <= 10:
        parser.error("task count/repeats must be positive and complexity must be 0..10")
    if not 1 <= args.voice_count <= 500:
        parser.error("voice-count must be 1..500")
    if not 1 <= args.alerts_per_case <= 100:
        parser.error("alerts-per-case must be 1..100")
    if any(not math.isfinite(loss) or not 0 <= loss <= 25 for loss in args.loss):
        parser.error("loss must contain finite percentages from 0 to 25")
    modes = tuple(dict.fromkeys(args.modes))
    run_id = uuid.uuid4().hex[:12]
    try:
        commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        git_dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], text=True).strip())
    except (OSError, subprocess.SubprocessError):
        commit = None
        git_dirty = None
    topology_sha256 = hashlib.sha256(Path("topology.clab.yml").read_bytes()).hexdigest()
    report = {
        "metadata": {"run_id": run_id, "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                     "git_commit": commit, "host_kernel": platform.release(), "topology": "topology.clab.yml",
                     "git_dirty": git_dirty, "topology_sha256": topology_sha256,
                     "node_count": 9, "seed": args.seed, "repeats": args.repeats,
                     "tasks_per_case_per_mode": args.tasks_per_case, "complexity_s": args.complexity,
                     "voice_packets_per_case_mode": args.voice_count,
                     "alerts_per_case_mode": args.alerts_per_case,
                     "scenarios": args.scenarios, "loss_pct": args.loss, "modes": modes,
                     "traffic_mix": "2:1 SOS:STATUS_UPDATE; sources node1/node4; fixed seed",
                     "latency_definition": "host-observed docker exec + HTTP + execution; successes only",
                     "p99_definition": "nearest-rank percentile of successful SOS task latency, >=100 samples",
                     "overhead_definition": "application UDP sent bytes/packets and BATMAN mgmt_tx counters summed across nine agents; BATMAN includes background control traffic"},
        "cases": [], "aggregate": {}, "error": None,
    }
    output_dir = Path("results")
    output_dir.mkdir(exist_ok=True)
    report_path = output_dir / f"research_benchmark_{run_id}.json"
    with report_path.open("x", encoding="utf-8") as file:
        json.dump(report, file)

    try:
        restore()
        wait_for_condition("all nine APIs", probe_nodes)
        wait_for_condition("unified mesh", lambda: probe("unified"), timeout_s=90)
        report["metadata"]["node_netem_profiles"] = {
            node: dict(line.split("=", 1) for line in docker_exec(
                node, ["sh", "-c", "env | grep '^NETEM_'"], 5).splitlines() if "=" in line)
            for node in NODES
        }
        if "centralized_k3s" in modes:
            health = json.loads(docker_exec("node1", ["curl", "-fsS", "--max-time", "3", f"{args.central_url}/health"], 5))
            if health.get("baseline") != "centralized_k3s" or not health.get("gateway_configured"):
                raise RuntimeError("central K3s baseline is unavailable")
        for repetition in range(args.repeats):
            rng = random.Random(args.seed + repetition)
            workload = [{"source_node": rng.choice(("node1", "node4")),
                         "priority": rng.choices(("SOS", "STATUS_UPDATE"), weights=(2, 1))[0],
                         "payload": f"synthetic emergency event {index}", "complexity": args.complexity}
                        for index in range(args.tasks_per_case)]
            for scenario in args.scenarios:
                for loss in args.loss:
                    changed = apply(scenario, loss)
                    started = time.monotonic()
                    wait_for_condition(f"{scenario} at {loss:g}% loss", lambda s=scenario: probe(s), timeout_s=90, consecutive=2)
                    recovery_ms = round((time.monotonic() - started) * 1000, 2)
                    case = {"repetition": repetition, "seed": args.seed + repetition,
                            "scenario": scenario, "loss_pct": loss, "applied": changed,
                            "convergence_probe_ms": recovery_ms, "modes": {}}
                    report["cases"].append(case)
                    ordered_modes = modes[repetition % len(modes):] + modes[:repetition % len(modes)]
                    for mode in ordered_modes:
                        before = signaling_snapshot()
                        batman_before = batman_snapshot()
                        phase = f"{scenario}-L{loss:g}-R{repetition}"
                        voice_session = uuid.uuid4().int & 0xFFFFFFFF
                        with ThreadPoolExecutor(max_workers=2) as executor:
                            voice_future = executor.submit(
                                docker_exec, "node4", ["python3", "-m", "agent.voice_probe",
                                "--target", "10.10.0.5", "--session", str(voice_session),
                                "--count", str(args.voice_count)], max(15, int(args.voice_count * 0.02) + 10))
                            alert_future = executor.submit(alert_probe, args.alerts_per_case)
                            rows = run_phase(phase, run_id, workload, (mode,), args.central_url)
                            voice_result = collect_voice_probe(voice_future, voice_session, args.voice_count)
                            try:
                                alert_result = alert_future.result()
                            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                                alert_result = {"error": f"{type(exc).__name__}: {exc}",
                                                "sent": args.alerts_per_case, "received": None}
                        after = signaling_snapshot()
                        batman_after = batman_snapshot()
                        delta = signaling_delta(before, after)
                        case["modes"][mode] = {"summary": summarize(rows, args.seed + repetition),
                                               "signaling_overhead": delta,
                                               "cnp_overhead_per_submitted_task": coordination_per_task(delta, len(rows)),
                                               "batman_management_overhead": batman_delta(batman_before, batman_after),
                                               "emergency_voice_probe": voice_result,
                                               "emergency_alert_probe": alert_result,
                                               "records": rows}
                        save(report_path, report)
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        try:
            restore()
            wait_for_condition("restored unified mesh", lambda: probe("unified"), timeout_s=90)
        except Exception as exc:
            report["restore_error"] = f"{type(exc).__name__}: {exc}"
        report["aggregate"] = aggregate_cases(report["cases"], args.seed)
        save(report_path, report)
        print(f"Benchmark report: {report_path}")


if __name__ == "__main__":
    main()
