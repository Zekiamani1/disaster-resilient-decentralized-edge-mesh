"""Pure scheduling policy for the centralized comparison baseline."""

import math

NODES = tuple(f"node{index}" for index in range(1, 10))


def choose_executor(statuses: list[dict]) -> dict:
    eligible = []
    for status in statuses:
        node_id = status.get("node_id")
        cpu = status.get("cpu_load")
        active = status.get("active_tasks")
        if (
            node_id in NODES
            and isinstance(cpu, (int, float)) and not isinstance(cpu, bool) and math.isfinite(cpu)
            and isinstance(active, int) and not isinstance(active, bool) and active >= 0
        ):
            eligible.append((float(cpu) + active * 20.0, node_id, status))
    if not eligible:
        raise ValueError("no reachable executor with valid status")
    return min(eligible)[2]
