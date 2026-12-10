import asyncio
import json
import hashlib
import hmac
import math
import os
import re
import socket
import subprocess
import time
import uuid
from collections import Counter
from dataclasses import asdict, dataclass
from typing import Any, Awaitable, Callable, Dict, Optional

import psutil
from icmplib import async_ping
from agent.validation import validate_task


@dataclass
class QoSWeights:
    """
    Bobot penilaian QoS untuk suatu prioritas task.
    @param latency: Bobot kecepatan koneksi (RTT).
    @param reliability: Bobot kestabilan koneksi (packet loss & TQ).
    @param compute: Bobot kapasitas resource komputasi (CPU & antrean).
    """

    latency: float = 0.33
    reliability: float = 0.33
    compute: float = 0.34

    def normalized(self) -> "QoSWeights":
        if any(not math.isfinite(value) or value < 0 for value in (self.latency, self.reliability, self.compute)):
            raise ValueError("QoS weights must be finite and non-negative")
        total = self.latency + self.reliability + self.compute
        if total <= 0:
            raise ValueError("QoS weights must have a positive sum")
        return QoSWeights(
            latency=self.latency / total,
            reliability=self.reliability / total,
            compute=self.compute / total,
        )


@dataclass
class BidMetrics:
    """Data metrik QoS milik node kandidat."""

    bidder_id: str
    bidder_ip: str
    cpu_load: float
    queue_len: int
    rtt_ms: float
    packet_loss: float
    tq: int
    extra: Dict[str, Any]


TaskHandler = Callable[[Dict[str, Any]], Awaitable[Dict[str, Any]]]
QoSScorer = Callable[[Dict[str, Any], Dict[str, Any]], float]
MetricsProvider = Callable[[], Awaitable[Dict[str, Any]]]


class _MeshProtocol(asyncio.DatagramProtocol):
    def __init__(self, mesh: "Mesh"):
        self.mesh = mesh
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport):
        self.transport = transport

    def datagram_received(self, data: bytes, addr):
        self.mesh._count_packet("received", data)
        try:
            msg = self.mesh._decode_udp(data)
        except (ValueError, UnicodeError):
            return
        if not isinstance(msg, dict):
            return

        msg_type = msg.get("type")
        if msg_type == "CFP":
            asyncio.create_task(self.mesh._handle_cfp(msg, addr))
        elif msg_type == "PROPOSE":
            self.mesh._handle_propose(msg, addr)
        elif msg_type == "AWARD":
            asyncio.create_task(self.mesh._handle_award(msg, addr))
        elif msg_type == "RESULT":
            self.mesh._handle_result(msg, addr)
        elif msg_type == "HEARTBEAT":
            self.mesh._handle_heartbeat(msg, addr)


class Mesh:
    """
    Objek jaringan mesh untuk mendistribusikan dan mengeksekusi task antar-node berdasarkan QoS.
    @param node_id: ID unik node ini.
    @param mesh_ip: IP address node pada interface mesh.
    @param broadcast_ip: IP broadcast jaringan mesh.
    @param udp_port: Port UDP komunikasi mesh.
    @param mesh_iface: Nama interface batman-adv (default: 'bat0').
    @param priority_profiles: Dictionary nama prioritas ke objek QoSWeights.
    @param default_weights: Bobot QoS default jika prioritas tidak terdaftar.
    @param task_handler: Fungsi async `handler(task_dict)` untuk memproses task yang diterima.
    """

    def __init__(
        self,
        node_id: str,
        mesh_ip: str,
        broadcast_ip: str = "10.10.0.255",
        udp_port: int = 9999,
        mesh_iface: str = "bat0",
        base_cpu_load: float = 15.0,
        auction_timeout: float = 0.35,
        execution_timeout: float = 2.0,
        priority_profiles: Optional[Dict[str, QoSWeights]] = None,
        default_weights: Optional[QoSWeights] = None,
        task_handler: Optional[TaskHandler] = None,
        qos_scorer: Optional[QoSScorer] = None,
        metrics_provider: Optional[MetricsProvider] = None,
        auth_key: Optional[bytes] = None,
    ):
        self.node_id = node_id
        self.mesh_ip = mesh_ip
        self.broadcast_ip = broadcast_ip
        self.udp_port = udp_port
        self.mesh_iface = mesh_iface
        self.base_cpu_load = base_cpu_load
        self.auction_timeout = auction_timeout
        self.execution_timeout = execution_timeout

        self.default_weights = (default_weights or QoSWeights()).normalized()
        self.priority_profiles: Dict[str, QoSWeights] = {}
        if priority_profiles:
            for name, weights in priority_profiles.items():
                self.priority_profiles[name.upper()] = weights.normalized()

        self.task_handler = task_handler
        self.qos_scorer = qos_scorer
        self.metrics_provider = metrics_provider
        self.auth_key = auth_key if auth_key is not None else os.getenv("MESH_AUTH_KEY", "").encode("utf-8")
        self._seen_message_ids: Dict[str, float] = {}

        self.active_tasks = 0
        self.completed_tasks = 0
        self.recent_load_bonus = 0.0
        self.last_decay_ts = time.time()

        self._protocol: Optional[_MeshProtocol] = None
        self._priority_send_socket: Optional[socket.socket] = None
        self._pending_auctions: Dict[str, Dict[str, dict]] = {}
        self._auction_tasks: Dict[str, str] = {}
        self._pending_results: Dict[str, asyncio.Future] = {}
        self._expected_results: Dict[str, tuple[str, str, str]] = {}
        self._inflight_tasks: set[str] = set()
        self._task_outcomes: Dict[str, tuple[str, Optional[dict], str]] = {}
        self._execution_cache: Dict[str, tuple[str, str, asyncio.Future]] = {}
        self._peer_last_seen: Dict[str, float] = {}
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._packet_counts: Counter = Counter()
        self._byte_counts: Counter = Counter()

    def set_priority(self, priority: str, weights: QoSWeights):
        """
        Mendaftarkan atau mengubah bobot QoS untuk prioritas tertentu.
        @param priority: Nama kategori prioritas (contoh: 'SOS').
        @param weights: Objek QoSWeights.
        """
        self.priority_profiles[priority.upper()] = weights.normalized()

    def set_task_handler(self, handler: TaskHandler):
        """
        Mengatur fungsi callback yang dipanggil saat node ini mengeksekusi task.
        @param handler: Fungsi async `(task: dict) -> dict`.
        """
        self.task_handler = handler

    def set_qos_scorer(self, scorer: QoSScorer):
        """
        Mengatur fungsi kustom untuk menilai skor QoS.
        @param scorer: Fungsi `(bid: dict, task: dict) -> float`.
        """
        self.qos_scorer = scorer

    async def start(self):
        """Mengaktifkan layanan mesh node (wajib dipanggil saat aplikasi startup)."""
        loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind(("0.0.0.0", self.udp_port))

        _, protocol = await loop.create_datagram_endpoint(
            lambda: _MeshProtocol(self), sock=sock
        )
        self._protocol = protocol
        self._priority_send_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._priority_send_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self._priority_send_socket.setsockopt(socket.IPPROTO_IP, socket.IP_TOS, 0xB8)
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self):
        """Release the heartbeat loop and UDP socket on application shutdown."""
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None
        if self._protocol and self._protocol.transport:
            self._protocol.transport.close()
        if self._priority_send_socket:
            self._priority_send_socket.close()
            self._priority_send_socket = None

    async def _heartbeat_loop(self):
        while True:
            self._send_udp({"type": "HEARTBEAT", "node_id": self.node_id, "mesh_ip": self.mesh_ip}, self.broadcast_ip)
            await asyncio.sleep(1.0)

    def _handle_heartbeat(self, message: dict, addr: tuple[str, int]):
        node_id = message.get("node_id")
        if (isinstance(node_id, str) and node_id in {f"node{i}" for i in range(1, 10)}
                and node_id != self.node_id and message.get("mesh_ip") == addr[0]
                and addr[0] == f"10.10.0.{node_id[4:]}"):
            self._peer_last_seen[node_id] = time.monotonic()

    def _count_packet(self, direction: str, data: bytes):
        try:
            message_type = json.loads(data).get("type", "INVALID")
        except (ValueError, AttributeError, TypeError):
            message_type = "INVALID"
        key = f"{direction}/{message_type}"
        self._packet_counts[key] += 1
        self._byte_counts[key] += len(data)

    def _encode_udp(self, message: dict) -> bytes:
        envelope = dict(message)
        if self.auth_key:
            envelope.update(message_id=uuid.uuid4().hex, sent_at=time.time())
            raw = json.dumps(envelope, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
            envelope["signature"] = hmac.new(self.auth_key, raw, hashlib.sha256).hexdigest()
        data = json.dumps(envelope, separators=(",", ":"), allow_nan=False).encode("utf-8")
        if len(data) > 8192:
            raise ValueError("UDP message exceeds 8192 bytes")
        return data

    def _decode_udp(self, data: bytes) -> dict:
        if len(data) > 8192:
            raise ValueError("UDP message exceeds 8192 bytes")
        message = json.loads(data.decode("utf-8"))
        if not isinstance(message, dict):
            raise ValueError("UDP message must be an object")
        if self.auth_key:
            signature = message.pop("signature", None)
            message_id = message.get("message_id")
            sent_at = message.get("sent_at")
            if (not isinstance(signature, str) or not isinstance(message_id, str) or len(message_id) != 32
                    or isinstance(sent_at, bool) or not isinstance(sent_at, (int, float))
                    or not math.isfinite(sent_at) or abs(time.time() - sent_at) > 30):
                raise ValueError("invalid UDP authentication envelope")
            raw = json.dumps(message, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
            expected = hmac.new(self.auth_key, raw, hashlib.sha256).hexdigest()
            if not hmac.compare_digest(signature, expected) or message_id in self._seen_message_ids:
                raise ValueError("invalid or repeated UDP signature")
            self._seen_message_ids[message_id] = time.monotonic()
            if len(self._seen_message_ids) > 10000:
                cutoff = time.monotonic() - 35
                self._seen_message_ids = {key: seen for key, seen in self._seen_message_ids.items() if seen >= cutoff}
        return message

    def _send_udp(self, message: dict, target_ip: str):
        if self._protocol and self._protocol.transport:
            data = self._encode_udp(message)
            self._count_packet("sent", data)
            if message.get("priority") == "SOS" and self._priority_send_socket:
                self._priority_send_socket.sendto(data, (target_ip, self.udp_port))
            else:
                self._protocol.transport.sendto(data, (target_ip, self.udp_port))

    def get_node_load(self) -> float:
        """Mengambil nilai beban komputasi node saat ini (0.0 - 100.0)."""
        now = time.time()
        elapsed = now - self.last_decay_ts
        if elapsed > 0:
            self.recent_load_bonus = max(0.0, self.recent_load_bonus - elapsed * 8.0)
            self.last_decay_ts = now

        sys_cpu = psutil.cpu_percent(interval=None) * 0.15
        queue_penalty = self.active_tasks * 22.0
        return min(
            100.0,
            round(self.base_cpu_load + sys_cpu + self.recent_load_bonus + queue_penalty, 2),
        )

    def get_mesh_originators(self) -> Dict[str, Any]:
        """Mengambil informasi node tetangga dan kualitas jaringan dari batman-adv."""
        tq_values = []
        raw_output = ""
        try:
            raw_output = subprocess.check_output(
                ["batctl", "meshif", self.mesh_iface, "o"],
                stderr=subprocess.STDOUT,
                text=True,
                timeout=0.5,
            )
            for match in re.findall(r"\(\s*(\d+)\)", raw_output):
                tq_values.append(int(match))
        except Exception as e:
            raw_output = str(e)

        avg_tq = int(sum(tq_values) / len(tq_values)) if tq_values else None
        return {
            "neighbor_count": len(tq_values),
            "avg_tq": avg_tq,
            "quality_state": "measured" if tq_values else "unknown",
            "raw_table": raw_output.strip(),
        }

    async def measure_link_qos(self, target_ip: str) -> Dict[str, float]:
        """
        Mengukur kualitas jaringan menuju IP node tertentu.
        @param target_ip: IP address node tujuan pada jaringan mesh.
        @return: Dictionary berisi 'rtt_ms', 'packet_loss', dan 'tq'.
        """
        if target_ip == self.mesh_ip:
            return {"rtt_ms": 2.0, "packet_loss": 0.0, "tq": 255}

        bat_info = self.get_mesh_originators()
        try:
            host = await async_ping(
                target_ip, count=2, interval=0.04, timeout=0.25, privileged=True
            )
            if host.is_alive:
                rtt = round(host.avg_rtt, 2)
                loss = round(host.packet_loss, 2)
                tq = max(50, int((bat_info["avg_tq"] or 50) * (1.0 - loss * 0.5)))
                return {"rtt_ms": rtt, "packet_loss": loss, "tq": tq}
        except Exception:
            pass
        return {"rtt_ms": 999.0, "packet_loss": 1.0, "tq": 0}

    def calculate_qos_score(self, bid: Dict[str, Any], task: Dict[str, Any]) -> float:
        """
        Menghitung skor akhir QoS (0.0 - 100.0) untuk menentukan kelayakan node kandidat.
        @param bid: Data metrik QoS dari node kandidat.
        @param task: Data task yang akan dijalankan.
        @return: Skor QoS (semakin besar semakin diprioritaskan).
        """
        if self.qos_scorer:
            return round(float(self.qos_scorer(bid, task)), 2)

        rtt = float(bid.get("rtt_ms", 999.0))
        loss = float(bid.get("packet_loss", 1.0))
        tq = int(bid.get("tq", 0))
        cpu_load = float(bid.get("cpu_load", 100.0))
        queue_len = int(bid.get("queue_len", 0))

        if loss >= 1.0 or tq <= 0:
            return 0.0

        task_weights_raw = task.get("qos_weights")
        if isinstance(task_weights_raw, dict):
            weights = QoSWeights(
                latency=float(task_weights_raw.get("latency", self.default_weights.latency)),
                reliability=float(task_weights_raw.get("reliability", self.default_weights.reliability)),
                compute=float(task_weights_raw.get("compute", self.default_weights.compute)),
            ).normalized()
        else:
            priority_key = str(task.get("priority", "")).upper()
            weights = self.priority_profiles.get(priority_key, self.default_weights)

        latency_score = max(0.0, 100.0 - (rtt * 1.4))
        reliability_score = (1.0 - loss) * 100.0 * (tq / 255.0)
        compute_score = max(0.0, 100.0 - cpu_load - (queue_len * 15.0))

        score = (
            (weights.latency * latency_score)
            + (weights.reliability * reliability_score)
            + (weights.compute * compute_score)
        )
        return round(score, 2)

    @staticmethod
    def _task_fingerprint(task: dict) -> str:
        """Canonical task representation for detecting reuse of an ID with new data."""
        return json.dumps(task, sort_keys=True, separators=(",", ":"), allow_nan=False)

    async def _handle_cfp(self, cfp: dict, addr: tuple[str, int]):
        task_id = cfp.get("task_id")
        auction_id = cfp.get("auction_id")
        coordinator_ip = cfp.get("coordinator_ip")
        if not all(isinstance(value, str) and value for value in (task_id, auction_id, cfp.get("coordinator_id"), coordinator_ip)):
            return
        if addr[0] != coordinator_ip:
            return

        link_qos = await self.measure_link_qos(coordinator_ip)
        if link_qos["packet_loss"] >= 1.0:
            return

        extra_metrics = {}
        if self.metrics_provider:
            try:
                extra_metrics = await self.metrics_provider()
            except Exception:
                extra_metrics = {}

        metrics = BidMetrics(
            bidder_id=self.node_id,
            bidder_ip=self.mesh_ip,
            cpu_load=self.get_node_load(),
            queue_len=self.active_tasks,
            rtt_ms=link_qos["rtt_ms"],
            packet_loss=link_qos["packet_loss"],
            tq=int(link_qos["tq"]),
            extra=extra_metrics,
        )

        proposal = {"type": "PROPOSE", "task_id": task_id, "auction_id": auction_id,
                    "priority": cfp.get("priority"), **asdict(metrics)}
        self._send_udp(proposal, coordinator_ip)

    def _handle_propose(self, proposal: dict, addr: tuple[str, int]):
        auction_id = proposal.get("auction_id")
        if not isinstance(auction_id, str):
            return
        auction = self._pending_auctions.get(auction_id)
        if auction is None or proposal.get("task_id") != self._auction_tasks.get(auction_id):
            return
        bidder_id = proposal.get("bidder_id")
        bidder_ip = proposal.get("bidder_ip")
        if not isinstance(bidder_id, str) or not bidder_id or not isinstance(bidder_ip, str) or bidder_ip != addr[0]:
            return
        if bidder_id == self.node_id and bidder_ip != self.mesh_ip:
            return
        try:
            if isinstance(proposal.get("cpu_load"), bool) or isinstance(proposal.get("rtt_ms"), bool) or isinstance(proposal.get("packet_loss"), bool):
                return
            cpu_load = float(proposal["cpu_load"])
            queue_len = proposal["queue_len"]
            rtt_ms = float(proposal["rtt_ms"])
            packet_loss = float(proposal["packet_loss"])
            tq = proposal["tq"]
        except (KeyError, TypeError, ValueError):
            return
        if (
            not all(math.isfinite(value) for value in (cpu_load, rtt_ms, packet_loss))
            or not 0 <= cpu_load <= 100
            or not isinstance(queue_len, int) or isinstance(queue_len, bool) or queue_len < 0
            or rtt_ms < 0 or not 0 <= packet_loss <= 1
            or not isinstance(tq, int) or isinstance(tq, bool) or not 0 <= tq <= 255
        ):
            return
        auction[bidder_id] = {
            **proposal,
            "cpu_load": cpu_load,
            "rtt_ms": rtt_ms,
            "packet_loss": packet_loss,
        }

    async def _handle_award(self, award_msg: dict, addr: tuple[str, int]):
        task_id = award_msg.get("task_id")
        auction_id = award_msg.get("auction_id")
        coordinator_id = award_msg.get("coordinator_id")
        coordinator_ip = award_msg.get("coordinator_ip")
        task = award_msg.get("task")
        if not all(isinstance(value, str) and value for value in (task_id, auction_id, coordinator_id, coordinator_ip)):
            return
        if coordinator_ip != addr[0] or not isinstance(task, dict) or task.get("task_id") != task_id:
            return
        try:
            validate_task(task)
            fingerprint = self._task_fingerprint(task)
        except (TypeError, ValueError):
            return

        cached = self._execution_cache.get(task_id)
        if cached is None:
            output_fut = asyncio.get_running_loop().create_future()
            self._execution_cache[task_id] = (coordinator_id, fingerprint, output_fut)
            self.active_tasks += 1
            self.recent_load_bonus = min(65.0, self.recent_load_bonus + 16.0)
            self.last_decay_ts = time.time()
            try:
                output = await self.task_handler(task) if self.task_handler else {"status": "COMPLETED"}
                if not isinstance(output, dict):
                    raise ValueError("task handler returned a non-object result")
                json.dumps(output, allow_nan=False)
                if output.get("status") == "COMPLETED":
                    self.completed_tasks += 1
            except asyncio.CancelledError:
                output_fut.set_result({"status": "FAILED", "error": "execution cancelled"})
                raise
            except Exception as exc:
                output = {"status": "FAILED", "error": str(exc)}
            finally:
                self.active_tasks = max(0, self.active_tasks - 1)
            output_fut.set_result(output)
        elif cached[0] != coordinator_id or cached[1] != fingerprint:
            output = {"status": "CONFLICT", "error": "task_id reused with different task or coordinator"}
        else:
            output = await asyncio.shield(cached[2])

        result_msg = {
            "type": "RESULT",
            "task_id": task_id,
            "auction_id": auction_id,
            "executed_by": self.node_id,
            "executor_ip": self.mesh_ip,
            "coordinator_id": coordinator_id,
            "output": output,
            "priority": task.get("priority"),
        }
        self._send_udp(result_msg, coordinator_ip)

    def _handle_result(self, result_msg: dict, addr: tuple[str, int]):
        auction_id = result_msg.get("auction_id")
        if not isinstance(auction_id, str):
            return
        expected = self._expected_results.get(auction_id)
        fut = self._pending_results.get(auction_id)
        if expected is None or fut is None or fut.done():
            return
        task_id, bidder_id, bidder_ip = expected
        if (
            result_msg.get("task_id") != task_id
            or result_msg.get("coordinator_id") != self.node_id
            or result_msg.get("executed_by") != bidder_id
            or result_msg.get("executor_ip") != bidder_ip
            or addr[0] != bidder_ip
            or not isinstance(result_msg.get("output"), dict)
        ):
            return
        fut.set_result(result_msg)

    def get_status(self) -> Dict[str, Any]:
        """
        Mengambil informasi status node dan jaringan mesh saat ini.
        @return: Dictionary berisi informasi beban node, profil prioritas, dan tabel routing.
        """
        bat_info = self.get_mesh_originators()
        return {
            "node_id": self.node_id,
            "mesh_ip": self.mesh_ip,
            "mesh_iface": self.mesh_iface,
            "cpu_load": self.get_node_load(),
            "active_tasks": self.active_tasks,
            "completed_tasks": self.completed_tasks,
            "priority_profiles": {k: asdict(v) for k, v in self.priority_profiles.items()},
            "batman_originators": bat_info["raw_table"],
            "mesh_quality_state": bat_info["quality_state"],
            "healthy_peers": sorted(node for node, seen in self._peer_last_seen.items() if time.monotonic() - seen <= 3.0),
            "signaling_overhead": {"packets": dict(self._packet_counts), "bytes": dict(self._byte_counts)},
        }

    async def distribute_task(self, task: Dict[str, Any]) -> Dict[str, Any]:
        """
        Mengirimkan task untuk diproses oleh node terbaik yang tersedia di jaringan mesh.
        @param task: Dictionary berisi data task (contoh: 'task_id', 'priority', 'payload', atau 'qos_weights').
        @return: Dictionary hasil eksekusi beserta node pemenang dan metrik telemetri.
        """
        t0 = time.time()
        task = dict(task)
        task_id = task.get("task_id")
        if task_id is None:
            task_id = f"task-{uuid.uuid4().hex}"
            task["task_id"] = task_id
        if not isinstance(task_id, str) or not task_id:
            raise ValueError("task_id must be a non-empty string")
        fingerprint = self._task_fingerprint(task)
        previous = self._task_outcomes.get(task_id)
        if previous is not None:
            if previous[0] != fingerprint:
                raise ValueError("task_id reused with different task data")
            if previous[1] is not None:
                return previous[1]
            raise RuntimeError(previous[2])
        if task_id in self._inflight_tasks:
            raise RuntimeError("task_id is already in progress")

        priority = str(task.get("priority", "DEFAULT"))
        auction_id = uuid.uuid4().hex
        self._inflight_tasks.add(task_id)
        self._pending_auctions[auction_id] = {}
        self._auction_tasks[auction_id] = task_id
        award_dispatched = False
        try:
            cfp_msg = {
                "type": "CFP",
                "task_id": task_id,
                "auction_id": auction_id,
                "coordinator_id": self.node_id,
                "coordinator_ip": self.mesh_ip,
                "priority": priority,
                "metadata": {k: v for k, v in task.items() if k != "payload"},
            }
            self._send_udp(cfp_msg, self.broadcast_ip)
            await asyncio.sleep(self.auction_timeout)

            unique_bids = {}
            for proposal in self._pending_auctions[auction_id].values():
                proposal["qos_score"] = self.calculate_qos_score(proposal, task)
                if math.isfinite(proposal["qos_score"]) and proposal["qos_score"] > 0:
                    unique_bids[proposal["bidder_id"]] = proposal

            if self.node_id not in unique_bids:
                self_bid = {
                    "bidder_id": self.node_id,
                    "bidder_ip": self.mesh_ip,
                    "cpu_load": self.get_node_load(),
                    "queue_len": self.active_tasks,
                    "rtt_ms": 2.0,
                    "packet_loss": 0.0,
                    "tq": 255,
                    "extra": {},
                }
                self_bid["qos_score"] = self.calculate_qos_score(self_bid, task)
                unique_bids[self.node_id] = self_bid

            ranked_bids = sorted(unique_bids.values(), key=lambda bid: bid["qos_score"], reverse=True)
            candidate = ranked_bids[0]
            consensus_ms = round((time.time() - t0) * 1000.0, 2)
            result_fut = asyncio.get_running_loop().create_future()
            self._pending_results[auction_id] = result_fut
            self._expected_results[auction_id] = (task_id, candidate["bidder_id"], candidate["bidder_ip"])

            award_msg = {
                "type": "AWARD",
                "task_id": task_id,
                "auction_id": auction_id,
                "coordinator_id": self.node_id,
                "coordinator_ip": self.mesh_ip,
                "qos_score": candidate["qos_score"],
                "priority": priority,
                "task": task,
            }
            result_msg = None
            for attempt in range(2):
                award_dispatched = True
                self._send_udp(award_msg, candidate["bidder_ip"])
                try:
                    result_msg = await asyncio.wait_for(
                        asyncio.shield(result_fut), timeout=self.execution_timeout / 2
                    )
                    break
                except asyncio.TimeoutError:
                    if attempt == 1:
                        error = "Task outcome unknown after AWARD retries; no second executor was selected"
                        self._task_outcomes[task_id] = (fingerprint, None, error)
                        raise RuntimeError(error)

            assert result_msg is not None

            if result_msg["output"].get("status") != "COMPLETED":
                error = f"Executor reported {result_msg['output'].get('status', 'UNKNOWN')} for task {task_id}"
                self._task_outcomes[task_id] = (fingerprint, None, error)
                raise RuntimeError(error)

            e2e_ms = round((time.time() - t0) * 1000.0, 2)
            response = {
                "task_id": task_id,
                "auction_id": auction_id,
                "priority": priority,
                "coordinator": self.node_id,
                "assigned_node": candidate["bidder_id"],
                "winning_qos_score": candidate["qos_score"],
                "consensus_ms": consensus_ms,
                "e2e_latency_ms": e2e_ms,
                "reachable_bidders": [bid["bidder_id"] for bid in ranked_bids],
                "bids_detail": [
                    {
                        "node": bid["bidder_id"],
                        "qos_score": bid["qos_score"],
                        "rtt_ms": bid["rtt_ms"],
                        "cpu_load": bid["cpu_load"],
                        "tq": bid["tq"],
                    }
                    for bid in ranked_bids
                ],
                "execution": result_msg,
            }
            self._task_outcomes[task_id] = (fingerprint, response, "")
            return response
        finally:
            if award_dispatched and task_id not in self._task_outcomes:
                self._task_outcomes[task_id] = (
                    fingerprint, None, "Task outcome unknown after interrupted AWARD",
                )
            self._pending_auctions.pop(auction_id, None)
            self._auction_tasks.pop(auction_id, None)
            self._pending_results.pop(auction_id, None)
            self._expected_results.pop(auction_id, None)
            self._inflight_tasks.discard(task_id)
