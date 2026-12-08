import math
import random


def nearest_rank(values: list[float], percentile: int) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[math.ceil(percentile * len(ordered) / 100) - 1], 2)


def wilson_95(successes: int, total: int) -> list[float] | None:
    if total == 0:
        return None
    z = 1.959963984540054
    p = successes / total
    denominator = 1 + z * z / total
    center = (p + z * z / (2 * total)) / denominator
    radius = z * math.sqrt(p * (1 - p) / total + z * z / (4 * total * total)) / denominator
    return [round(100 * max(0, center - radius), 2), round(100 * min(1, center + radius), 2)]


def bootstrap_mean_95(values: list[float], seed: int, samples: int = 1000) -> list[float] | None:
    if len(values) < 2:
        return None
    rng = random.Random(seed)
    means = sorted(sum(rng.choices(values, k=len(values))) / len(values) for _ in range(samples))
    return [round(means[int(0.025 * samples)], 2), round(means[int(0.975 * samples) - 1], 2)]


def summarize(rows: list[dict], seed: int) -> dict:
    successful = [row for row in rows if row.get("success")]
    latency = [row["observed_latency_ms"] for row in successful]
    emergency = [row["observed_latency_ms"] for row in successful if row["priority"] == "SOS"]
    by_priority = {}
    by_source = {}
    for field, output in (("priority", by_priority), ("source_node", by_source)):
        for label in sorted({row[field] for row in rows}):
            subset = [row for row in rows if row[field] == label]
            done = sum(bool(row.get("success")) for row in subset)
            output[label] = {"submitted": len(subset), "completed": done,
                             "completion_pct": round(100 * done / len(subset), 2)}
    return {
        "submitted": len(rows), "completed": len(successful),
        "completion_pct": round(100 * len(successful) / len(rows), 2) if rows else None,
        "completion_wilson_95_pct": wilson_95(len(successful), len(rows)),
        "mean_latency_ms": round(sum(latency) / len(latency), 2) if latency else None,
        "mean_latency_bootstrap_95_ms": bootstrap_mean_95(latency, seed),
        "p50_latency_ms": nearest_rank(latency, 50),
        "p95_latency_ms": nearest_rank(latency, 95),
        "p99_sos_task_latency_ms": nearest_rank(emergency, 99) if len(emergency) >= 100 else None,
        "sos_success_samples": len(emergency),
        "by_priority": by_priority,
        "by_source_node": by_source,
        "p99_note": "SOS task latency; requires >=100 successful SOS samples" if len(emergency) < 100 else None,
    }
