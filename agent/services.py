import asyncio
import base64
import hashlib
import hmac
import json
import math
import os
import socket
import struct
import time
import uuid
from collections import deque

VOICE_PORT = 10000
ALERT_PORT = 10001
MAX_VOICE_FRAME_BYTES = 80  # 20 ms at <=32 kbit/s of encoded audio payload
VOICE_HEADER = struct.Struct("!II")  # session ID, sequence number
VOICE_TIMESTAMP = struct.Struct("!d")
VOICE_TAG_BYTES = 16


def encode_voice_frame(session_id: int, sequence: int, frame: bytes, auth_key: bytes | None = None) -> bytes:
    if not isinstance(session_id, int) or not 0 <= session_id < 2**32:
        raise ValueError("session_id must be uint32")
    if not isinstance(sequence, int) or not 0 <= sequence < 2**32:
        raise ValueError("sequence must be uint32")
    if not isinstance(frame, bytes) or not 1 <= len(frame) <= MAX_VOICE_FRAME_BYTES:
        raise ValueError("voice frame must contain 1..80 encoded bytes")
    key = auth_key if auth_key is not None else os.getenv("MESH_AUTH_KEY", "").encode("utf-8")
    payload = VOICE_HEADER.pack(session_id, sequence)
    if key:
        payload += VOICE_TIMESTAMP.pack(time.time())
    payload += frame
    if key:
        payload += hmac.new(key, payload, hashlib.sha256).digest()[:VOICE_TAG_BYTES]
    return payload


class _Receiver(asyncio.DatagramProtocol):
    def __init__(self, callback):
        self.callback = callback

    def datagram_received(self, data, addr):
        self.callback(data, addr)


class EmergencyServices:
    def __init__(self, mesh_ip: str, auth_key: bytes | None = None):
        self.mesh_ip = mesh_ip
        self.auth_key = auth_key if auth_key is not None else os.getenv("MESH_AUTH_KEY", "").encode("utf-8")
        self.alerts = deque(maxlen=100)
        self.voice_frames = deque(maxlen=500)
        self._seen_alerts = deque(maxlen=1000)
        self._alert_transport = None
        self._voice_transport = None
        self._last_voice_sent: dict[tuple[str, int], float] = {}
        self._last_voice_received: dict[tuple[str, int], int] = {}

    async def start(self):
        loop = asyncio.get_running_loop()
        try:
            for port, callback, label in (
                (ALERT_PORT, self._receive_alert, "_alert_transport"),
                (VOICE_PORT, self._receive_voice, "_voice_transport"),
            ):
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                    sock.setsockopt(socket.IPPROTO_IP, socket.IP_TOS, 0xB8)  # EF DSCP
                    sock.bind((self.mesh_ip, port))
                    transport, _ = await loop.create_datagram_endpoint(lambda cb=callback: _Receiver(cb), sock=sock)
                except Exception:
                    sock.close()
                    raise
                setattr(self, label, transport)
        except Exception:
            self.stop()
            raise

    def stop(self):
        for transport in (self._alert_transport, self._voice_transport):
            if transport:
                transport.close()

    def _receive_alert(self, data: bytes, addr):
        if len(data) > 512:
            return
        try:
            message = json.loads(data)
            if (not isinstance(message, dict) or not isinstance(message.get("alert_id"), str)
                    or not isinstance(message.get("message"), str) or len(message["message"]) > 256
                    or message["alert_id"] in self._seen_alerts):
                return
            if self.auth_key:
                signature = message.pop("signature", None)
                sent_at = message.get("sent_at")
                if (not isinstance(signature, str) or isinstance(sent_at, bool)
                        or not isinstance(sent_at, (int, float)) or not math.isfinite(sent_at)
                        or abs(time.time() - sent_at) > 30):
                    return
                raw = json.dumps(message, sort_keys=True, separators=(",", ":")).encode("utf-8")
                expected = hmac.new(self.auth_key, raw, hashlib.sha256).hexdigest()
                if not hmac.compare_digest(signature, expected):
                    return
        except (ValueError, UnicodeError):
            return
        self._seen_alerts.append(message["alert_id"])
        self.alerts.append({**message, "received_from": addr[0], "received_at": time.time()})

    def _receive_voice(self, data: bytes, addr):
        overhead = VOICE_TIMESTAMP.size + VOICE_TAG_BYTES if self.auth_key else 0
        if not VOICE_HEADER.size + overhead < len(data) <= VOICE_HEADER.size + overhead + MAX_VOICE_FRAME_BYTES:
            return
        session_id, sequence = VOICE_HEADER.unpack_from(data)
        if self.auth_key:
            expected = hmac.new(self.auth_key, data[:-VOICE_TAG_BYTES], hashlib.sha256).digest()[:VOICE_TAG_BYTES]
            if not hmac.compare_digest(data[-VOICE_TAG_BYTES:], expected):
                return
            sent_at = VOICE_TIMESTAMP.unpack_from(data, VOICE_HEADER.size)[0]
            if not math.isfinite(sent_at) or abs(time.time() - sent_at) > 30:
                return
            frame = data[VOICE_HEADER.size + VOICE_TIMESTAMP.size:-VOICE_TAG_BYTES]
        else:
            frame = data[VOICE_HEADER.size:]
        key = (addr[0], session_id)
        if sequence <= self._last_voice_received.get(key, -1):
            return
        self._last_voice_received[key] = sequence
        record = {"session_id": session_id, "sequence": sequence,
                  "frame_b64": base64.b64encode(frame).decode("ascii"),
                  "received_from": addr[0], "received_at": time.time()}
        if frame.startswith(b"EMPR") and len(frame) >= 12:
            sent_at = struct.unpack_from("!d", frame, 4)[0]
            latency_ms = (time.monotonic() - sent_at) * 1000
            if 0 <= latency_ms < 60000:
                record["probe_latency_ms"] = round(latency_ms, 3)
        self.voice_frames.append(record)

    def send_alert(self, message: str, target_ip: str) -> str:
        if not self._alert_transport:
            raise RuntimeError("alert service not started")
        if not isinstance(message, str) or not 1 <= len(message) <= 256:
            raise ValueError("alert message must be 1..256 characters")
        alert_id = uuid.uuid4().hex
        packet = {"alert_id": alert_id, "message": message, "sent_at": time.time()}
        if self.auth_key:
            raw = json.dumps(packet, sort_keys=True, separators=(",", ":")).encode("utf-8")
            packet["signature"] = hmac.new(self.auth_key, raw, hashlib.sha256).hexdigest()
        data = json.dumps(packet, separators=(",", ":")).encode("utf-8")
        if len(data) > 512:
            raise ValueError("alert exceeds 512 bytes")
        self._alert_transport.sendto(data, (target_ip, ALERT_PORT))
        return alert_id

    def send_voice(self, target_ip: str, session_id: int, sequence: int, frame: bytes):
        if not self._voice_transport:
            raise RuntimeError("voice service not started")
        packet = encode_voice_frame(session_id, sequence, frame, self.auth_key)
        key = (target_ip, session_id)
        now = time.monotonic()
        if now - self._last_voice_sent.get(key, 0) < 0.02:
            raise ValueError("voice frames must be paced at 20 ms or slower")
        self._last_voice_sent[key] = now
        self._voice_transport.sendto(packet, (target_ip, VOICE_PORT))
