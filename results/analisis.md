# Analisis akhir berdasarkan run lab yang tersedia

**Tanggal analisis:** 9 Desember 2026. **Cakupan:** sembilan container pada satu laptop Linux, BATMAN-adv dan `tc netem`. Hasil ini menutup analisis atas data yang sudah terkumpul, bukan klaim bahwa semua kondisi bencana atau perangkat radio nyata telah tervalidasi.

## Sumber dan metode

- PoC CNP dua fase: `telemetry_report_63d2f517fa68.json`.
- Perbandingan mesh utuh dan partisi: `baseline_comparison_8e70749be9ee.json` (seed 10, 12 task per fase dan mode).
- Empat pola gangguan pada loss 2%: `research_benchmark_7fdb8e9d8a14.json` (`one_bridge`, `split`) dan `research_benchmark_71dd95607120.json` (`isolate_node1`, `isolate_node4`), masing-masing enam task per mode/pola.
- Variasi `split` pada loss 5%, 15%, dan 25%: `research_benchmark_ad7d6d4e6967.json`, `research_benchmark_5465a165532d.json`, dan `research_benchmark_f383e98d621e.json`, masing-masing enam task per mode.
- Pengulangan `split` loss 25%: `research_benchmark_b31c9dde4da1.json`, seed 20 dan 21, masing-masing 12 task per mode. Laporan berisi dua kasus lengkap, `error: null`, tanpa `restore_error`, dan output terminal menyatakan mesh utuh kembali `ready`. Kernel host `7.3.7-arch1-1`; laporan menandai working tree Git kotor.

Setiap kasus memakai workload sintetis yang sama untuk keempat mode: sumber node1/node4, campuran SOS dan `STATUS_UPDATE`, durasi pemrosesan target 0,1 detik. Loss 2–25% adalah **parameter netem pada interface**, bukan jaminan rasio loss end-to-end. Mode dieksekusi berurutan, dengan urutan awal diputar antar-pengulangan. *Completion* berarti hasil `COMPLETED` diterima dan tervalidasi; outcome tidak pasti dihitung sebagai **belum terkonfirmasi**, bukan otomatis tidak dieksekusi. Latensi pada tabel pembanding diukur dari host dan mencakup `docker exec`, HTTP, serta pemrosesan; rata-rata/P95 dihitung hanya dari task sukses.

## 1. Mesh utuh dibanding partisi

Pada PoC, CNP menyelesaikan 12/12 task saat mesh utuh dan 12/12 saat dua link antarkluster diputus. Semua 12 task fase utuh melihat bidder lintas cluster, sedangkan pada fase partisi tidak ada bidder lintas cluster. Konektivitas pulih setelah `heal`.

| Fase, 12 task per mode | CNP | Greedy lokal | Plain BATMAN, service node5 | Master K3s |
| --- | ---: | ---: | ---: | ---: |
| Mesh utuh | 12/12 | 12/12 | 12/12 | 12/12 |
| Dua cluster terpisah | 12/12 | 12/12 | 6/12 | 6/12 |

Plain BATMAN pada pengujian ini memakai **service tetap di node5**, sehingga request dari node1 gagal ketika cluster terpisah. Master terpusat adalah satu controller aplikasi di K3s dengan gateway node1; request dari node4 gagal karena master tidak dapat menjangkau sisi itu. Baseline ini bukan scheduler Kubernetes dengan sembilan worker, dan `plain_batman` bukan klaim bahwa routing BATMAN-adv sendiri gagal.

## 2. Empat pola gangguan pada loss 2%

| Pola partisi | CNP | Greedy lokal | Plain BATMAN | Master K3s |
| --- | ---: | ---: | ---: | ---: |
| Satu bridge antarkluster tersisa | 6/6 | 6/6 | 6/6 | 6/6 |
| Dua bridge putus (`split`) | 6/6 | 6/6 | 2/6 | 4/6 |
| Node1 terisolasi | 6/6 | 6/6 | 2/6 | 4/6 |
| Node4 terisolasi | 6/6 | 6/6 | 0/6 | 4/6 |

Keenam task per kasus hanya menunjukkan perilaku jalur pada satu run kecil. Pada isolasi node4, probe voice yang membaca hasil melalui mesh mengembalikan `received: null`; angka tersebut **bukan** 100% loss. Harness pembacaan telah diperbaiki setelah run ini, tetapi perbaikannya belum divalidasi pada skenario isolasi yang sama.

## 3. Variasi loss pada `split`

| Loss netem | Jumlah task per mode | CNP | Greedy lokal | Plain BATMAN | Master K3s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2% | 6 | 6/6 | 6/6 | 2/6 | 4/6 |
| 5% | 6 | 6/6 | 6/6 | 2/6 | 4/6 |
| 15% | 6 | 6/6 | 6/6 | 2/6 | 4/6 |
| 25%, seed 10 | 6 | 5/6 | 6/6 | 2/6 | 4/6 |
| 25%, seed 20 dan 21 | 24 | **23/24 (95,83%)** | **24/24 (100%)** | **10/24 (41,67%)** | **14/24 (58,33%)** |

Baris terakhir berasal dari **satu laporan dengan dua pengulangan**, bukan gabungan dengan baris seed 10. Per pengulangan, CNP 12/12 lalu 11/12; greedy 12/12 lalu 12/12; plain BATMAN 5/12 lalu 5/12; K3s 7/12 lalu 7/12. Sumber kegagalan pada 24 task terakhir memperjelas mekanismenya:

| Mode, `split` 25% | Dari node1 | Dari node4 | SOS | STATUS_UPDATE |
| --- | ---: | ---: | ---: | ---: |
| CNP | 13/14 | 10/10 | 16/16 | 7/8 |
| Greedy lokal | 14/14 | 10/10 | 16/16 | 8/8 |
| Plain BATMAN | 0/14 | 10/10 | 6/16 | 4/8 |
| Master K3s | 14/14 | 0/10 | 10/16 | 4/8 |

Satu kegagalan CNP dalam pengulangan kedua adalah `STATUS_UPDATE` dari node1 dengan HTTP 503: `Task outcome unknown after AWARD retries; no second executor was selected`. Koordinator tidak menerima `RESULT` yang valid setelah retry ke executor yang sama. Laporan tidak dapat memastikan apakah executor sempat menjalankan task; keputusan untuk tidak memilih executor kedua mencegah klaim keberhasilan palsu dan risiko eksekusi ganda tanpa deteksi. Run kecil seed 10 pada loss 25% juga mencatat satu outcome CNP tidak pasti, sehingga 100% completion **tidak** didukung pada kondisi ini.

## 4. Biaya dan latensi pada pengulangan `split` 25%

| Mode | Completion | Rata-rata latensi task sukses | P95 task sukses | CNP UDP terkirim per task |
| --- | ---: | ---: | ---: | ---: |
| CNP | 23/24 | 550,03 ms | 526,30 ms | 6,67 paket; sekitar 2.923 byte |
| Greedy lokal | 24/24 | 154,26 ms | 156,69 ms | 0 |
| Plain BATMAN | 10/24 | 825,07 ms | 1.634,45 ms | 0 |
| Master K3s | 14/24 | 3.606,18 ms | 10.407,16 ms | 0 |

Rata-rata CNP lebih tinggi dari P95 karena satu sukses berlatensi tinggi; keduanya memakai himpunan task sukses yang sama tetapi mengukur aspek berbeda. Greedy lokal paling cepat pada workload sintetis ringan karena menjalankan task di sumber tanpa auction atau transfer. Keberhasilan greedy tidak membuktikan kemampuan membagi beban jika sumber kehabisan sumber daya. CNP membayar waktu auction dan traffic koordinasi untuk bisa memilih pelaksana lain dalam komponen yang masih terhubung; beberapa task pada run ini memang dieksekusi node lain. Counter CNP di tabel hanya datagram koordinasi yang dikirim; heartbeat BATMAN dan traffic latar belakang tetap ada pada semua mode. Counter `mgmt_tx` BATMAN mencakup OGM/control traffic selama interval yang berbeda panjang, sehingga total antarmode tidak dapat dibaca sebagai biaya BATMAN per task.

Interval Wilson 95% yang dihitung harness untuk completion 24 task adalah CNP 79,76–99,26%, greedy 86,20–100%, plain BATMAN 24,47–61,17%, dan K3s 38,83–75,53%. Interval tersebut bersifat **deskriptif**: task dalam satu run berbagi topologi dan kondisi jaringan, sehingga asumsi sampel independen tidak sepenuhnya terpenuhi. P99 task SOS tidak tersedia karena tiap mode hanya memiliki paling banyak 16 sampel SOS sukses, di bawah ambang 100 yang dipakai harness.

## Kesimpulan empiris

Pada testbed satu laptop ini, CNP mempertahankan alokasi task pada kedua komponen yang terhubung secara internal setelah partisi. Pada pengulangan `split` loss 25%, hasil terkonfirmasi CNP 23/24, lebih tinggi daripada service tetap node5 (10/24) dan master K3s dengan gateway node1 (14/24). Perbedaan ini sesuai dengan lokasi service/master ketika cluster terpisah. CNP **tidak** unggul atas greedy lokal untuk keberhasilan atau latensi pada task sintetis ringan: greedy 24/24 dan sekitar 154 ms rata-rata sukses. Nilai tambah CNP yang tampak adalah kemampuan memilih node lain saat jalur mesh tersedia, tetapi manfaatnya di bawah tekanan CPU/antrean nyata belum diukur.

## Keterbatasan dan validitas

1. Semua node adalah container pada satu laptop; gangguan link virtual dan netem tidak mewakili radio, mobilitas, atau kegagalan host fisik.
2. Task berupa `asyncio.sleep(0.1)` dan beban CPU sebagian sintetis. Hasil tidak mengukur layanan darurat sungguhan, throughput kerja berat, atau percakapan suara.
3. Empat pola partisi diuji pada loss 2%; sweep 5–25% baru untuk `split`. Pengulangan lebih besar hanya dua seed pada `split` 25%. Angka enam task pada sebagian besar kasus rentan berubah antar-run.
4. Baseline memiliki kebijakan penempatan dan jalur berbeda: greedy selalu lokal, plain BATMAN ke service node5, K3s melalui master/gateway node1. Kegagalan saat partisi mencerminkan desain baseline yang diuji; tidak boleh digeneralisasi ke semua rancangan Kubernetes atau BATMAN-adv.
5. Mode berjalan berurutan, bukan serentak; kondisi netem nominal sama tetapi kondisi latar belakang dapat berubah. Waktu host-observed mencakup overhead `docker exec` dan hanya task sukses, sehingga nilai latensi tidak menggambarkan seluruh pengalaman request gagal.
6. Percobaan `research_benchmark_59000d79a4ba.json` dan `research_benchmark_c42b297b53b1.json` berhenti sebelum task karena probe readiness; keduanya **tidak** masuk tabel completion. Perubahan probe berikutnya lolos run `b31c9dde4da1`, tetapi waktu probe 57,17 detik dan 40,08 detik adalah durasi sampai kriteria polling terpenuhi, bukan waktu pemulihan jaringan yang presisi.
7. Probe voice dan alert memakai jalur node4→node5 yang sama pada tiap mode, sehingga perbedaan delivery antarbaris tidak mengukur kebijakan alokasi task. Pada isolasi node4, hasil voice lama tidak terukur. P99 voice dan manfaat prioritas `tc` saat antrean penuh belum divalidasi.
8. Outcome CNP yang tidak pasti tetap tidak dapat dikonfirmasi dari laporan ketika `RESULT` hilang. Cache hasil hanya hidup selama proses agen berjalan; crash/restart berada di luar cakupan proyek.

**Status akhir yang dapat dipertanggungjawabkan:** PoC sembilan node, pemulihan mesh, empat pola partisi, empat baseline, dan sweep `split` 2–25% telah dibuktikan pada run lab yang tercatat. Klaim reliabilitas umum, P99 SOS, manfaat prioritas traffic, serta keunggulan atas greedy lokal tetap **belum terbukti** oleh data ini. Tidak ada angka yang diisi dari run yang berhenti sebelum workload.
