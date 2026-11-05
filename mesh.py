import asyncio
import json
import re
import socket
import subprocess
import time
from dataclasses import asdict, dataclass
from typing import Any, Awaitable, Callable, Dict, Optional

import psutil
from icmplib import async_ping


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
        total = self.latency + self.reliability + self.compute
        if total <= 0:
            return QoSWeights(0.33, 0.33, 0.34)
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
        try:
            msg = json.loads(data.decode("utf-8"))
        except Exception:
            return

        msg_type = msg.get("type")
        if msg_type == "CFP":
            asyncio.create_task(self.mesh._handle_cfp(msg))
        elif msg_type == "PROPOSE":
            self.mesh._handle_propose(msg)
        elif msg_type == "AWARD":
            asyncio.create_task(self.mesh._handle_award(msg))
        elif msg_type == "RESULT":
            self.mesh._handle_result(msg)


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

        self.active_tasks = 0
        self.completed_tasks = 0
        self.recent_load_bonus = 0.0
        self.last_decay_ts = time.time()

        self._protocol: Optional[_MeshProtocol] = None
        self._pending_auctions: Dict[str, list] = {}
        self._pending_results: Dict[str, asyncio.Future] = {}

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

    def _send_udp(self, message: dict, target_ip: str):
        if self._protocol and self._protocol.transport:
            data = json.dumps(message).encode("utf-8")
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

        avg_tq = int(sum(tq_values) / len(tq_values)) if tq_values else 220
        return {
            "neighbor_count": len(tq_values),
            "avg_tq": avg_tq,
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
                tq = max(50, int(bat_info["avg_tq"] * (1.0 - loss * 0.5)))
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

    async def _handle_cfp(self, cfp: dict):
        task_id = cfp["task_id"]
        coordinator_ip = cfp["coordinator_ip"]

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

        proposal = {"type": "PROPOSE", "task_id": task_id, **asdict(metrics)}
        self._send_udp(proposal, coordinator_ip)

    def _handle_propose(self, proposal: dict):
        task_id = proposal.get("task_id")
        if task_id in self._pending_auctions:
            self._pending_auctions[task_id].append(proposal)

    async def _handle_award(self, award_msg: dict):
        task_id = award_msg["task_id"]
        coordinator_ip = award_msg["coordinator_ip"]

        self.active_tasks += 1
        self.recent_load_bonus = min(65.0, self.recent_load_bonus + 16.0)
        self.last_decay_ts = time.time()

        try:
            if self.task_handler:
                exec_output = await self.task_handler(award_msg.get("task", award_msg))
            else:
                exec_output = {"status": "COMPLETED"}
            self.completed_tasks += 1

            result_msg = {
                "type": "RESULT",
                "task_id": task_id,
                "executed_by": self.node_id,
                "executor_ip": self.mesh_ip,
                "coordinator_id": award_msg["coordinator_id"],
                "output": exec_output,
            }
            self._send_udp(result_msg, coordinator_ip)
        finally:
            self.active_tasks = max(0, self.active_tasks - 1)

    def _handle_result(self, result_msg: dict):
        task_id = result_msg.get("task_id")
        fut = self._pending_results.get(task_id)
        if fut and not fut.done():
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
        }

    async def distribute_task(self, task: Dict[str, Any]) -> Dict[str, Any]:
        """
        Mengirimkan task untuk diproses oleh node terbaik yang tersedia di jaringan mesh.
        @param task: Dictionary berisi data task (contoh: 'task_id', 'priority', 'payload', atau 'qos_weights').
        @return: Dictionary hasil eksekusi beserta node pemenang dan metrik telemetri.
        """
        t0 = time.time()
        task_id = str(task.get("task_id", f"task-{int(t0 * 1000)}"))
        priority = str(task.get("priority", "DEFAULT"))

        self._pending_auctions[task_id] = []

        cfp_msg = {
            "type": "CFP",
            "task_id": task_id,
            "coordinator_id": self.node_id,
            "coordinator_ip": self.mesh_ip,
            "priority": priority,
            "metadata": {k: v for k, v in task.items() if k != "payload"},
        }
        self._send_udp(cfp_msg, self.broadcast_ip)

        await asyncio.sleep(self.auction_timeout)
        proposals = self._pending_auctions.pop(task_id, [])

        unique_bids = {}
        for p in proposals:
            bidder = p["bidder_id"]
            p["qos_score"] = self.calculate_qos_score(p, task)
            if p["qos_score"] > 0:
                unique_bids[bidder] = p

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

        ranked_bids = sorted(unique_bids.values(), key=lambda x: x["qos_score"], reverse=True)
        consensus_ms = round((time.time() - t0) * 1000.0, 2)

        loop = asyncio.get_running_loop()
        for candidate in ranked_bids:
            result_fut = loop.create_future()
            self._pending_results[task_id] = result_fut

            award_msg = {
                "type": "AWARD",
                "task_id": task_id,
                "coordinator_id": self.node_id,
                "coordinator_ip": self.mesh_ip,
                "qos_score": candidate["qos_score"],
                "task": task,
            }
            self._send_udp(award_msg, candidate["bidder_ip"])

            try:
                result_msg = await asyncio.wait_for(result_fut, timeout=self.execution_timeout)
                e2e_ms = round((time.time() - t0) * 1000.0, 2)
                return {
                    "task_id": task_id,
                    "priority": priority,
                    "coordinator": self.node_id,
                    "assigned_node": candidate["bidder_id"],
                    "winning_qos_score": candidate["qos_score"],
                    "consensus_ms": consensus_ms,
                    "e2e_latency_ms": e2e_ms,
                    "reachable_bidders": [b["bidder_id"] for b in ranked_bids],
                    "bids_detail": [
                        {
                            "node": b["bidder_id"],
                            "qos_score": b["qos_score"],
                            "rtt_ms": b["rtt_ms"],
                            "cpu_load": b["cpu_load"],
                            "tq": b["tq"],
                        }
                        for b in ranked_bids
                    ],
                    "execution": result_msg,
                }
            except asyncio.TimeoutError:
                continue
            finally:
                self._pending_results.pop(task_id, None)

        raise RuntimeError("Seluruh node kandidat gagal merespons eksekusi task")
