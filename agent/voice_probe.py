import argparse
import json
import math
import socket
import struct
import time
import urllib.request

from agent.services import VOICE_PORT, encode_voice_frame


def nearest_rank(values: list[float], percentile: int):
    ordered = sorted(values)
    return ordered[math.ceil(percentile / 100 * len(ordered)) - 1] if ordered else None


def run(target_ip: str, session_id: int, count: int) -> dict:
    if not 1 <= count <= 500:
        raise ValueError("count must be 1..500 because receiver history is bounded")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_TOS, 0xB8)
    try:
        start = time.monotonic()
        for sequence in range(count):
            deadline = start + sequence * 0.02
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            frame = b"EMPR" + struct.pack("!d", time.monotonic()) + bytes(68)
            sock.sendto(encode_voice_frame(session_id, sequence, frame), (target_ip, VOICE_PORT))
    finally:
        sock.close()
    time.sleep(1.0)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(f"http://{target_ip}:8000/voice/frames?session_id={session_id}", timeout=5) as response:
        rows = json.load(response)["frames"]
    seen = {row["sequence"]: row for row in rows if 0 <= row["sequence"] < count}
    latencies = [row["probe_latency_ms"] for row in seen.values() if "probe_latency_ms" in row]
    return {"target_ip": target_ip, "session_id": session_id, "sent": count,
            "received": len(seen), "packet_loss_pct": round(100 * (count - len(seen)) / count, 2),
            "p50_packet_latency_ms": nearest_rank(latencies, 50),
            "p95_packet_latency_ms": nearest_rank(latencies, 95),
            "p99_packet_latency_ms": nearest_rank(latencies, 99) if len(latencies) >= 100 else None,
            "p99_note": "requires >=100 received packets" if len(latencies) < 100 else None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True)
    parser.add_argument("--session", type=int, required=True)
    parser.add_argument("--count", type=int, default=200)
    args = parser.parse_args()
    print(json.dumps(run(args.target, args.session, args.count), indent=2))


if __name__ == "__main__":
    main()
