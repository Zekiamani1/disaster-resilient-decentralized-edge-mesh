import json
import math

MAX_TASK_BYTES = 4096
MAX_COMPLEXITY_S = 10.0
PRIORITIES = frozenset({"SOS", "STATUS_UPDATE"})


def validate_task(task: dict) -> dict:
    """Reject malformed or excessive tasks before UDP or local execution."""
    if not isinstance(task, dict):
        raise ValueError("task must be an object")
    task_id = task.get("task_id")
    if not isinstance(task_id, str) or not 1 <= len(task_id) <= 128 or not task_id.isprintable():
        raise ValueError("task_id must be 1-128 printable characters")
    if task.get("priority") not in PRIORITIES:
        raise ValueError("priority must be SOS or STATUS_UPDATE")
    complexity = task.get("complexity", 0.2)
    if isinstance(complexity, bool) or not isinstance(complexity, (int, float)) or not math.isfinite(complexity) or not 0 <= complexity <= MAX_COMPLEXITY_S:
        raise ValueError("complexity must be a finite number from 0 to 10 seconds")
    weights = task.get("qos_weights")
    if weights is not None:
        if not isinstance(weights, dict) or set(weights) != {"latency", "reliability", "compute"}:
            raise ValueError("qos_weights must contain latency, reliability, compute")
        values = list(weights.values())
        if any(isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0 for value in values) or sum(values) <= 0:
            raise ValueError("qos_weights must be finite, non-negative and have a positive sum")
    try:
        encoded = json.dumps(task, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise ValueError("task must be finite JSON data") from exc
    if len(encoded) > MAX_TASK_BYTES:
        raise ValueError(f"task exceeds {MAX_TASK_BYTES} bytes")
    return task
