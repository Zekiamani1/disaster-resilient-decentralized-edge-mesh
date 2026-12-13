# Disaster-Resilient Decentralized Edge Mesh PoC (BATMAN-adv + Contract Net Protocol + QoS)

Proof of Concept (PoC) untuk **Decentralized Multi-Agent Swarm Orchestration** pada jaringan **Edge Mesh** dengan pemisahan modular antara:
1. **Modular Mesh Layer (`agent/mesh.py` - class `Mesh`)**: Mengelola discovery `batman-adv`, pengukuran QoS link/resource, konfigurasi bobot prioritas (`QoSWeights`), serta seluruh pesan internal Contract Net Protocol (`CFP` -> `PROPOSE` -> `AWARD` -> `RESULT`) murni melalui **UDP di atas interface mesh `bat0`**.
2. **Main Application Layer (`agent/main.py`)**: Berisi fungsi pemrosesan task (`process_task`), konfigurasi prioritas, dan endpoint CNP:
   - `GET /status`: Melihat status node, profil prioritas QoS, dan tabel routing `batman-adv`.
   - `POST /submit_task`: Menerima data/task baru dari sumber terdekat untuk didistribusikan melalui `mesh.distribute_task()`.

---

## Arsitektur & Topologi (9 Node -> Partisi 2 Cluster)

```
Cluster 1: node1, node2, node3, node6, node7 (5 node)
Cluster 2: node4, node5, node8, node9 (4 node)

Internal cluster 1: node1--node2--node3--node6--node7--node1
                    node1--node3 (link tambahan)
Internal cluster 2: node4--node5--node8--node9--node4
Antarkluster:       node2:eth3--node4:eth2
                    node3:eth3--node5:eth2
```

Setiap `nodeN` memakai alamat `10.10.0.N/24` di `bat0`. Dua link antarkluster tetap menjadi target `scripts/partition.sh`, sehingga node baru tetap terhubung di dalam cluster masing-masing saat partisi.

- **Public API (HTTP Port 8000 — `agent/main.py`)**:
  - `GET /status`
  - `POST /submit_task`
- **Internal Mesh Transport (UDP Port 9999 di `bat0` — `agent/mesh.py`)**:
  - `CFP` (Broadcast `10.10.0.255:9999`): Coordinator meminta penawaran QoS dari seluruh node di partisi `batman-adv` saat ini.
  - `PROPOSE` (Unicast UDP): Kandidat mengirim metrik RTT, Packet Loss, `batctl` TQ, dan beban CPU/antrean.
  - `AWARD` (Unicast UDP): Coordinator mengirim task ke pemenang dengan skor QoS terbaik.
  - `RESULT` (Unicast UDP): Pemenang mengeksekusi `task_handler` (`process_task`) dan mengembalikan hasil ke Coordinator via UDP.

Setiap pesan CNP kini membawa `auction_id` untuk menghubungkan `CFP`, `PROPOSE`, `AWARD`, dan `RESULT` pada auction yang sama. Koordinator memeriksa ID task, ID auction, dan identitas pelaksana sebelum menerima hasil. `AWARD` yang tidak dijawab dikirim ulang satu kali ke **pelaksana yang sama**; executor menyimpan hasil berdasarkan `task_id` sehingga pengiriman ulang tidak menjalankan task lagi. Jika dua percobaan tetap tidak menghasilkan `RESULT`, API melaporkan outcome tidak pasti (HTTP 503) dan tidak otomatis memilih pelaksana lain. API `GET /status` dan format request `POST /submit_task` tetap; respons sukses menambahkan `auction_id`.

Saat lab dibuat oleh `run_poc.sh`, pesan CNP dan heartbeat memakai HMAC-SHA256 dengan `message_id` serta batas umur 30 detik. Kunci sementara dibangkitkan saat deploy dan dibagikan lewat environment container. Pesan lama tanpa autentikasi atau `auction_id` tidak diterima oleh lab baru. Executor menyimpan hasil task dalam memori proses agar `AWARD` yang dikirim ulang tidak menjalankan task dua kali. Koordinator juga menyimpan outcome sementara dalam memori. State ini hilang saat proses restart; eksperimen proyek berfokus pada putusnya link dan partisi jaringan, bukan crash atau restart node.

---

## Cara Menjalankan (Di Linux Native / VM)

```bash
chmod +x run_poc.sh scripts/*.sh simulate.py
./run_poc.sh
```

`run_poc.sh` melakukan deploy lab baru dan berhenti bila container lab `edge-mesh-cnp` lama masih ada. Simpan hasil yang diperlukan sebelum menghancurkan lab lama secara manual. Skrip mendeteksi apakah Docker perlu dijalankan melalui `sudo`, tetapi menjalankan Python sebagai akun pengguna agar laporan baru tidak dimiliki root. Jika direktori `results/` dari run lama tidak dapat ditulis, perbaiki kepemilikannya sebelum menjalankan simulasi.

Timeout CNP dapat diatur saat deploy, misalnya `CNP_AUCTION_TIMEOUT=0.5 CNP_EXECUTION_TIMEOUT=3 ./run_poc.sh`; satuannya detik dan berlaku untuk semua node. Mengubahnya memerlukan deploy ulang lab. Parameter benchmark diatur lewat opsi CLI tanpa mengubah kode.

Sebelum workload dimulai, `simulate.py` memeriksa API dan alamat `bat0` pada kesembilan node, lalu menunggu konektivitas mesh utuh. Setelah dua link antarkluster diturunkan, harness memeriksa bahwa semua node tetap dapat dijangkau dari koordinator cluster masing-masing dan komunikasi antarkluster terputus. Seusai workload, link dipulihkan dan konektivitas diperiksa lagi. Kondisi yang tidak tercapai dalam batas waktu menghentikan eksperimen dengan diagnostik. Workload tetap 12 task per fase sehingga hasil skala 9 node belum merupakan benchmark kapasitas.

Hasil task baru dihitung sukses bila ID task, ID auction, koordinator, pelaksana, dan `execution.output.status == "COMPLETED"` cocok. Kegagalan dicatat di record task. Setiap run menulis berkas baru `results/telemetry_report_<run_id>.json`; laporan lama `results/telemetry_report.json` tidak ditimpa. Field `consensus_ms` tetap dipertahankan untuk kompatibilitas dan berarti waktu auction, bukan konsensus terdistribusi. Task saat ini tetap workload sintetis.

Pemeriksaan statis tanpa menjalankan lab:

```bash
python3 -B -m py_compile agent/*.py baseline/*.py experiments/*.py simulate.py compare_baselines.py research_benchmark.py
bash -n run_poc.sh scripts/*.sh
python3 -B -m unittest discover -s tests -v
```

Run image `results/telemetry_report_63d2f517fa68.json` menunjukkan 12/12 task CNP berhasil pada mesh utuh maupun saat partisi, serta pemulihan konektivitas setelah `heal`. `results/baseline_comparison_8e70749be9ee.json` menguji keempat mode pada fase utuh/partisi. Tabel, kesimpulan, dan batasan seluruh run tersedia di `results/analisis.md`.

## Baseline pembanding pada satu laptop

Empat mode tersedia dan telah diuji dalam satu run pembanding:

| Mode | Cara memilih pelaksana | Kegagalan yang diuji |
| --- | --- | --- |
| `cnp` | Auction CNP di atas `bat0` | Partisi mesh dan timeout hasil |
| `greedy_local` | Sumber langsung menjalankan task di node sendiri | Tetap lokal saat partisi; tidak memanfaatkan sumber daya node lain |
| `plain_batman` | Sumber mengirim langsung ke service tetap di node5 lewat `bat0` | Node5 tidak terjangkau |
| `centralized_k3s` | Satu master FastAPI pada K3s/k3d memilih status CPU + antrean terendah | Saat partisi, cluster node4, node5, node8, dan node9 tidak dapat dijangkau melalui gateway node1 |

Baseline K3s memakai **satu server K3s dalam k3d**, bukan sembilan worker K3s dan bukan scheduler bawaan Kubernetes. Master ditempatkan sebagai satu Deployment dan memakai `cpu_load` yang merupakan estimasi agen, bukan pengukuran CPU container yang terkalibrasi. Ia menghubungi node1 melalui jaringan manajemen Docker; node1 meneruskan probe dan eksekusi ke alamat `bat0`. Permintaan dari node4 pada fase partisi akan ditolak oleh master karena node4 tidak terjangkau dari gateway node1. Pengiriman awal dari harness ke master melalui jaringan manajemen adalah jalur di luar mesh; karena itu perbandingan ini terutama mengukur **keberhasilan alokasi dan latensi aplikasi dari host**, bukan latensi paket murni di mesh. Master dan node1 adalah titik kegagalan tunggal yang disengaja pada baseline.

Butuh `k3d` terpasang di host, selain Docker dan Containerlab. [Dokumentasi resmi k3d](https://k3d.io/stable/#installation) mencantumkan paket AUR `rancher-k3d-bin` untuk Arch Linux (`yay -S rancher-k3d-bin`). Pastikan `k3d version` berhasil sebelum menjalankan skrip deploy. Bila `k3d` belum tersedia, pilih `--modes cnp greedy_local plain_batman` saat menjalankan pembanding; mode default memerlukan master K3s. Setelah memperbarui kode, simpan hasil lama, hentikan lab lama secara sadar, dan deploy ulang dengan `./run_poc.sh` agar endpoint baseline ada di semua node. Kemudian:

```bash
sudo containerlab inspect -t topology.clab.yml  # bukti tampilan sembilan node
bash scripts/deploy_k3s_baseline.sh
curl -fsS http://127.0.0.1:18080/health
EDGE_DOCKER_SUDO=1 python3 compare_baselines.py --tasks-per-phase 12 --seed 10
```

Jika akun sudah memiliki akses Docker socket, `python3 compare_baselines.py` cukup. Jika Docker perlu `sudo`, jalankan `EDGE_DOCKER_SUDO=1 python3 compare_baselines.py ...` agar laporan tetap dimiliki akun Anda. `compare_baselines.py` mengembalikan link partisi ke kondisi awal dalam blok `finally`; jangan hentikan proses saat operasi link sedang berlangsung. Skrip ini mencatat setiap respons sukses/gagal, completion ratio, serta latensi host yang mencakup `docker exec` dan HTTP. P99 hanya dilaporkan bila ada sedikitnya 100 task sukses pada fase/mode tersebut. Gunakan `--tasks-per-phase 100` untuk sampel lebih besar. Laporan baru ditulis ke `results/baseline_comparison_<run_id>.json`. Mode dapat dibatasi, misalnya `--modes cnp greedy_local plain_batman` bila K3s belum tersedia. Jangan bandingkan angka latensi dari laporan ini langsung dengan `consensus_ms` karena definisinya berbeda.

Jika deploy K3s sebelumnya berhenti setelah cluster dibuat, jalankan ulang `bash scripts/deploy_k3s_baseline.sh`. Skrip memakai cluster `edge-baseline` yang masih berjalan dan menerapkan ulang Deployment; tidak perlu menghapus cluster atau lab Containerlab. Di dalam container server, skrip memakai `kubectl` langsung.

## Layanan darurat dan benchmark penelitian

Setiap node menyediakan `POST /emergency/alert` dan `GET /emergency/alerts` untuk peringatan UDP di mesh, serta `POST /voice/frame` dan `GET /voice/frames` untuk frame suara terkode yang disediakan klien. Frame dibatasi 80 byte setiap 20 ms (maksimum 32 kbit/s payload audio sebelum overhead protokol). Ketika lab dibuat lewat `run_poc.sh`, alert dan frame suara juga memakai HMAC dan penolakan replay. Sistem **tidak** menangkap suara dari mikrofon, memilih codec, melakukan playback, atau mengenkripsi media. `agent.voice_probe` mengirim frame uji bertanda waktu dan menghitung loss serta P50/P95/P99 latensi paket pada clock monotonic yang sama di satu laptop. Ini pengukuran paket virtual, bukan mutu percakapan manusia.

`init_mesh.sh` memasang antrean `tc prio` di `bat0`: datagram CNP bertanda `SOS` dikirim dengan DSCP EF, dan UDP port 10000 (voice) serta 10001 (alert) diarahkan ke band tertinggi; traffic lain ke band rendah. `tc netem` tetap berada pada interface data. Permintaan HTTP awal belum diberi kelas khusus. Konfigurasi kelas belum membuktikan perbaikan P99 tanpa pengujian saat antrean benar-benar padat. Periksa `tc -s qdisc show dev bat0` dan `tc -s filter show dev bat0 parent 1:` untuk melihat aturan dan counter.

`research_benchmark.py` menguji empat pola partisi (`one_bridge`, `split`, `isolate_node1`, `isolate_node4`) pada loss 2, 5, 15, dan 25 persen. Default: 100 task per mode/kasus, tiga pengulangan dengan seed tercatat, keempat mode termasuk master K3s, 200 paket probe suara dan 10 alert per mode/kasus. Laporan `results/research_benchmark_<run_id>.json` memuat tiap task, delivery alert, loss/latensi paket voice, completion ratio per sumber/prioritas, interval Wilson 95%, bootstrap 95% untuk mean latency, P50/P95, P99 task SOS bila sampel cukup, serta counter byte/paket UDP CNP/heartbeat dan counter `mgmt_tx` BATMAN-adv bila tersedia. Counter BATMAN mencakup traffic kontrol latar belakang selama interval, sehingga bukan biaya task murni. Host-observed latency mencakup pemanggilan `docker exec` dan HTTP, sehingga bukan latensi jaringan murni.

Uji singkat terbaru `results/research_benchmark_7fdb8e9d8a14.json` selesai untuk `one_bridge` dan `split` pada loss 2%, satu pengulangan dan enam task per mode/kasus. Laporan tidak mencatat error dan mesh kembali utuh; hasil pola ini dirangkum di `results/analisis.md`. Pada tahap run ini, empat pola partisi dan pengulangan belum diuji.

Percobaan `isolate_node1` berikutnya tersimpan di `results/research_benchmark_59000d79a4ba.json`, tetapi berhenti pada probe kesiapan jaringan sebelum mengirim task: node2 tidak dapat menjangkau node3/node6/node7 meskipun link internal cluster itu seharusnya tetap aktif. Mesh berhasil dipulihkan. Laporan ini bukan hasil pembanding; diagnosis interface dan BATMAN diperlukan sebelum mengulang skenario isolasi.

Diagnosis isolasi menunjukkan link internal tetap UP, tetapi originator BATMAN sempat kosong setelah interface utama awal menjadi inactive. `experiments/scenarios.py` kini melepas hardif link yang diputus dari `bat0` dan memasangnya kembali saat pemulihan. Validasi empat mode pada kedua pola isolasi memakai `results/research_benchmark_71dd95607120.json` di bawah.

Run berikutnya `results/research_benchmark_71dd95607120.json` menguji keempat mode pada `isolate_node1` dan `isolate_node4` dengan loss 2%, enam task per mode/skenario, dan satu pengulangan. CNP dan greedy lokal masing-masing 6/6 pada kedua skenario; plain BATMAN 2/6 dan 0/6; master K3s 4/6 dan 4/6. Mesh pulih sesudahnya. Tabel rinci, sumber kegagalan, dan batasan ada di `results/analisis.md`. Pada isolasi node4, probe voice belum terukur karena pengirim tidak bisa membaca API penerima melalui mesh. Harness kini dapat membaca API node penerima lewat Docker setelah pengiriman selesai; perubahan ini lulus tes lokal dan masih perlu diuji di lab. Jalur pengiriman frame tetap melalui mesh.

Run `results/research_benchmark_ad7d6d4e6967.json` dan `results/research_benchmark_5465a165532d.json` melanjutkan pola `split` pada loss 5% dan 15%, masing-masing dengan enam task per mode dan satu pengulangan. Pada kedua tingkat loss, CNP 6/6, greedy lokal 6/6, plain BATMAN 2/6, dan master K3s 4/6; mesh pulih sesudah tiap run. Pada loss 25% dalam `results/research_benchmark_f383e98d621e.json`, CNP 5/6 terkonfirmasi karena satu task memiliki outcome tidak diketahui setelah retry `AWARD`; greedy lokal 6/6, plain BATMAN 2/6, dan master K3s 4/6. Mesh juga pulih. Tabel keberhasilan, alasan kegagalan, dan batasan pengukuran tersedia di `results/analisis.md`. Pengulangan dengan sampel lebih besar dilaporkan pada paragraf berikutnya.

Percobaan pengulangan `results/research_benchmark_c42b297b53b1.json` berhenti sebelum task dikirim karena probe kesiapan `split` pada loss 25% gagal; mesh pulih. Laporan ini berisi `cases: []`, bukan hasil pembanding. Probe skenario kini memberi hingga tiga percobaan ping per pasangan agar kehilangan paket sesaat tidak langsung dianggap putus; jalur yang terus gagal tetap menahan benchmark. Perubahan ini lulus tes lokal dan belum divalidasi di lab.

Pengulangan setelah perbaikan probe berhasil pada `results/research_benchmark_b31c9dde4da1.json`: `split` loss 25%, seed 20 dan 21, 12 task per mode per pengulangan. Agregat CNP 23/24, greedy lokal 24/24, plain BATMAN 10/24, dan master K3s 14/24; mesh pulih. Analisis akhir yang memisahkan kesimpulan dan batasan ada di `results/analisis.md`. Satu hasil CNP tetap berstatus tidak diketahui setelah retry, sehingga jangan menyebutnya sukses.

Uji singkat terlebih dahulu setelah `./run_poc.sh` dan sebelum benchmark penuh:

```bash
sudo docker exec clab-edge-mesh-cnp-node1 curl -fsS http://127.0.0.1:8000/status
sudo docker run --rm edge-mesh-poc:latest python3 -c 'import agent.main; import baseline.central_master'
sudo docker exec clab-edge-mesh-cnp-node1 tc -s qdisc show dev bat0
sudo docker exec clab-edge-mesh-cnp-node1 curl -fsS -H 'Content-Type: application/json' \
  -d '{"message":"SOS smoke","target_node":"node4"}' http://127.0.0.1:8000/emergency/alert
sudo docker exec clab-edge-mesh-cnp-node4 curl -fsS http://127.0.0.1:8000/emergency/alerts
sudo docker exec clab-edge-mesh-cnp-node4 python3 -m agent.voice_probe \
  --target 10.10.0.5 --session 12345 --count 200
EDGE_DOCKER_SUDO=1 python3 research_benchmark.py --tasks-per-case 6 --repeats 1 \
  --loss 2 --scenarios one_bridge split --modes cnp greedy_local plain_batman --voice-count 100
```

Hilangkan `EDGE_DOCKER_SUDO=1` jika Docker dapat diakses tanpa `sudo`. Untuk perbandingan lengkap, deploy K3s melalui `bash scripts/deploy_k3s_baseline.sh`, lalu jalankan `EDGE_DOCKER_SUDO=1 python3 research_benchmark.py`; default penuh dapat memakan waktu lama di laptop. Opsi `--tasks-per-case`, `--repeats`, `--loss`, `--scenarios`, `--modes`, `--voice-count`, dan `--alerts-per-case` membatasi percobaan. P99 task SOS memerlukan sekurang-kurangnya 100 hasil SOS sukses per kasus/agregat; 100 task campuran saja biasanya belum cukup. Setelah gangguan atau interupsi, pulihkan seluruh link dan profil netem dengan `EDGE_DOCKER_SUDO=1 python3 -m experiments.scenarios restore`.

Uji gangguan dilakukan dengan mengubah link virtual atau packet loss pada lab Containerlab milik Anda. Benchmark singkat sudah mengirim probe voice dan alert dalam satu cluster serta mencatat counter protokol. Efektivitas prioritas `tc` saat kongesti, skenario voice lintas cluster, dan pengujian keamanan terhadap pesan tidak sah belum tervalidasi.

Untuk bukti gambar sembilan node, ambil tangkapan layar terminal setelah menjalankan `sudo containerlab inspect -t topology.clab.yml`; laporan JSON menyediakan bukti hasil task. Kode tidak membuat gambar hasil eksperimen secara otomatis.
