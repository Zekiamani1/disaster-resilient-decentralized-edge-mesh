# Disaster-Resilient Decentralized Edge Mesh PoC (BATMAN-adv + Contract Net Protocol + QoS)

Proof of Concept (PoC) untuk **Decentralized Multi-Agent Swarm Orchestration** pada jaringan **Edge Mesh** dengan pemisahan modular antara:
1. **Modular Mesh Layer (`agent/mesh.py` - class `Mesh`)**: Mengelola discovery `batman-adv`, pengukuran QoS link/resource, konfigurasi bobot prioritas (`QoSWeights`), serta seluruh pesan internal Contract Net Protocol (`CFP` -> `PROPOSE` -> `AWARD` -> `RESULT`) murni melalui **UDP di atas interface mesh `bat0`**.
2. **Main Application Layer (`agent/main.py`)**: Berisi fungsi pemrosesan task (`process_task`), konfigurasi prioritas, dan **hanya** mengekspos 2 endpoint publik:
   - `GET /status`: Melihat status node, profil prioritas QoS, dan tabel routing `batman-adv`.
   - `POST /submit_task`: Menerima data/task baru dari sumber terdekat untuk didistribusikan melalui `mesh.distribute_task()`.

---

## Arsitektur & Topologi (5 Node -> Partisi 2 Cluster)

```
   [Cluster 1]                                  [Cluster 2]
  node1 (10.10.0.1)                            node4 (10.10.0.4)
   /          \                                      |
  /            \        (Inter-Cluster Links)        |
node2 -------- node3 ============================= node5 (10.10.0.5)
(10.10.0.2)   (10.10.0.3)   node2:eth3<->node4:eth2
                            node3:eth3<->node5:eth2
```

- **Public API (HTTP Port 8000 — `agent/main.py`)**:
  - `GET /status`
  - `POST /submit_task`
- **Internal Mesh Transport (UDP Port 9999 di `bat0` — `agent/mesh.py`)**:
  - `CFP` (Broadcast `10.10.0.255:9999`): Coordinator meminta penawaran QoS dari seluruh node di partisi `batman-adv` saat ini.
  - `PROPOSE` (Unicast UDP): Kandidat mengirim metrik RTT, Packet Loss, `batctl` TQ, dan beban CPU/antrean.
  - `AWARD` (Unicast UDP): Coordinator mengirim task ke pemenang dengan skor QoS terbaik.
  - `RESULT` (Unicast UDP): Pemenang mengeksekusi `task_handler` (`process_task`) dan mengembalikan hasil ke Coordinator via UDP.

---

## Cara Menjalankan (Di Linux Native / VM)

```bash
chmod +x run_poc.sh scripts/*.sh simulate.py
./run_poc.sh
```
