# Laporan Akhir Proyek: Smart Building Energy Monitoring & Streaming Data Platform

**Mata Kuliah**: Pemrosesan dan Infrastruktur Data (PID)  
**Topik**: Topik 1 Varian A — Smart Building Energy (Gedung Perkantoran 10 Lantai)  
**Kelompok**: PID-D-10  

**Anggota Tim**:
1. **Boyjes Sam Domu Situngkir (245150300111040)** — *Ingestion & Streaming*
2. **Lutfi Maulana (245150301111021)** — *Storage & Warehouse*
3. **Muhammad Raihan Aqeela Akbar (245150301111002)** — *Orchestration & Data Quality*
4. **Akhtar Kael (245150300111036)** — *Dashboard & Integration*

> **Keterangan Sesi Pengujian & Pengambilan Bukti Eksekusi**:  
> Untuk membuktikan perilaku sistem secara autentik pada kondisi operasional malam hari (*off-peak*) maupun jam kerja aktif, seluruh bukti keluaran terminal dan tangkapan layar Grafana/Airflow pada laporan ini diambil dalam **dua sesi eksekusi layanan Docker Compose**:
> 1. **Sesi 1 — Senin, 30 November 2026, pukul 18:18–21:17 WIB**: Mencakup seluruh bukti pada **Bab 3 hingga Subbab 7.1** (sampel JSON telemetri malam hari, *Data Quality Audit*, eksekusi Airflow `@hourly`, dan deteksi `ENERGY_ANOMALY`). Pada akhir sesi malam hari, seluruh layanan dihentikan sementara menggunakan perintah `docker compose stop`.
> 2. **Sesi 2 — Selasa, 1 Desember 2026, pukul 08:05–08:34 WIB**: Seluruh layanan dijalankan kembali menggunakan perintah `docker compose up -d` untuk mengambil seluruh bukti pada **Subbab 7.2 hingga Bab 8** (deteksi `PEAK_DEMAND` $> 450\text{ kW}$ saat jam kerja aktif serta tiga temuan analitis Data Warehouse 7 hari).

---

## 1. Ringkasan Eksekutif & Deskripsi Masalah

Pengelola gedung perkantoran 10 lantai menghadapi tiga tantangan utama dalam efisiensi energi dan keandalan telemetri:
1. **Pemborosan Energi Tersembunyi (*Phantom Loads*)**: Sistem HVAC dan beban listrik yang tetap aktif pada malam hari atau akhir pekan saat lantai tidak berpenghuni.
2. **Risiko Penalti Beban Puncak (*Peak Demand Penalty*)**: Tarif listrik memberlakukan penalti apabila total daya gedung melewati ambang Kontrak Daya sebesar **450 kW** pada jendela evaluasi 15 menit.
3. **Kualitas Data Sensor IoT**: Gangguan lapangan berupa nilai hilang (`null`), nilai fisik mustahil (*out-of-range*), pesan duplikat akibat pengiriman ulang, dan penurunan nilai kumulatif `energy_kwh` (*reset*/kesalahan meteran).

Proyek ini membangun sistem siber-fisik *end-to-end* berbasis Docker Compose dengan arsitektur *Lambda* (jalur *streaming real-time* berlatensi $< 1$ menit + jalur *batch analytics* Star Schema 7 hari) dan visualisasi terpadu Grafana tanpa login (`http://localhost:3000`).

---

## 2. Arsitektur Sistem *End-to-End*

Sistem terdiri atas 13 layanan kontainer terkoordinasi yang berjalan lokal tanpa konfigurasi manual (`docker compose up -d --build`).

![Diagram Arsitektur End-to-End](./src/assets/architecture.png)

### Penjelasan Aliran Data & Periode Pemrosesan
1. **Pembangkitan & Ingestion**: Simulator Python (`src/simulator/`) membangkitkan telemetri 30 perangkat dengan laju **1 detik sekali** per perangkat (~30 pesan/detik) ke Mosquitto MQTT (`1883`), lalu diteruskan secara *event-driven* oleh Bridge (`src/bridge/`) ke Kafka topik `building-telemetry`.
2. **Jalur Real-Time (Streaming)**: PySpark Structured Streaming (`src/streaming/`) membaca Kafka dengan *trigger* **5 detik** dan *watermark* **1 menit**, mengisolasi data cacat fisik ke `telemetry-quarantine`, menghitung *sliding window* **1 menit** (*slide* 30 detik) dan **15 menit** (*slide* 1 menit), melakukan audit DQ *streaming* tiap **30 detik**, serta mendeteksi anomali ($|z| > 3$) dan beban puncak ($> 450\text{ kW}$) menggunakan referensi MySQL ke `live_window_metrics` dan `live_alerts`.
3. **Jalur Batch & Data Warehouse**: `raw-sink` mengarsipkan pesan mentah ke MongoDB (`raw_telemetry`, *flush* tiap 50 pesan atau 2 detik). Apache Airflow menjalankan `dag_hourly_etl` (`@hourly` + pemicu awal otomatis saat *startup*) dengan Pandas `DataQualityInspector` untuk memuat agregat jam-an ke Star Schema PostgreSQL (`fact_reading_hourly`), serta `dag_daily_baseline` (`@daily`) untuk memperbarui 480 profil *baseline* di MySQL.

---

## 3. Skema Pesan & Daftar Perangkat (30 Unit)

Seluruh perangkat memancarkan JSON dengan *envelope* seragam wajib (`device_id`, `device_type`, `location_id`, `timestamp`, `data`).

**Waktu Pengambilan Sampel JSON Aktual**: **Senin, 30 November 2026, pukul 19:35 WIB (`2026-11-30T12:35:24Z`–`12:35:44Z`)** dari koleksi `raw_telemetry` MongoDB:

1. **Smart Meter (`smart_meter`)**
```json
{
  "device_id": "MTR-F07",
  "device_type": "smart_meter",
  "location_id": "FLOOR-07",
  "timestamp": "2026-11-30T12:35:24Z",
  "data": {
    "power_kw": 12.9,
    "energy_kwh": 13500.1179,
    "voltage_v": 220.1
  }
}
```

2. **HVAC Unit (`hvac`)**
```json
{
  "device_id": "HVAC-F07",
  "device_type": "hvac",
  "location_id": "FLOOR-07",
  "timestamp": "2026-11-30T12:35:24Z",
  "data": {
    "setpoint_c": 21.3,
    "supply_temp_c": 25.5,
    "status": "OFF"
  }
}
```

3. **Sensor Okupansi (`occupancy`)**
```json
{
  "device_id": "OCC-F10",
  "device_type": "occupancy",
  "location_id": "FLOOR-10",
  "timestamp": "2026-11-30T12:35:44Z",
  "data": {
    "people_count": 2,
    "co2_ppm": 427.2
  }
}
```

> **Kaitan Pembacaan dengan Waktu Pengambilan (`19:35 WIB` / $> 17.00$ WIB):**  
> Karena data diambil pada pukul **19:35 WIB** (di luar jam kerja kantor 08.00–17.00 WIB), simulator otomatis berada pada **pola malam hari (*off-peak*)**: unit `HVAC-F07` berstatus **`OFF`** dengan suhu suplai naik menuju suhu ruang (`25.5 °C`), `OCC-F10` hanya mendeteksi **`2` orang** dengan kadar CO2 rendah (`427.2 ppm`, mendekati udara luar), dan konsumsi daya `MTR-F07` turun menjadi **`12.9 kW`** (jauh lebih rendah dibandingkan jam kerja aktif yang berkisar 40–55 kW).

| Perangkat | Jumlah | ID Perangkat | Field & Rentang Normal | Perilaku Diurnal |
|---|---|---|---|---|
| **Smart Meter** (`smart_meter`) | 10 unit | `MTR-F01` s.d. `MTR-F10` | `power_kw`: 5–80 kW<br/>`energy_kwh`: kumulatif naik<br/>`voltage_v`: 210–230 V | Naik signifikan pada jam kerja (08.00–17.00) hari kerja; rendah pada malam dan akhir pekan. |
| **HVAC Unit** (`hvac`) | 10 unit | `HVAC-F01` s.d. `HVAC-F10` | `setpoint_c`, `supply_temp_c`: 16–28 °C<br/>`status`: `ON` / `OFF` | Aktif (`ON`) saat okupansi kerja; mati/hemat (`OFF`) saat malam & akhir pekan. |
| **Sensor Okupansi** (`occupancy`) | 10 unit | `OCC-F01` s.d. `OCC-F10` | `people_count`: 0–150 orang<br/>`co2_ppm`: 400–1500 ppm | Mengukur kepadatan lantai & kadar CO2 secara proporsional. |

---

## 4. Desain Star Schema Data Warehouse

Data warehouse dibangun pada PostgreSQL (`smart_building_dwh`) mengikuti saran Star Schema Topik 1:
* **Tabel Fakta**: `fact_reading_hourly` (agregat per perangkat per jam, termasuk `kwh_per_person`), `fact_alert`.
* **Tabel Dimensi**: `dim_location` (10 lantai), `dim_device` (30 perangkat), `dim_time` (jam, hari, `is_weekend`), `dim_alert_type` (`ENERGY_ANOMALY`, `PEAK_DEMAND`).
* **Tabel Operasional**: `dq_audit_log` (audit kualitas data lengkap dengan `energy_drop_count`), `live_window_metrics`, dan `live_alerts`.

![ERD Star Schema Data Warehouse](./src/assets/star_schema_erd.png)

**Bukti Keluaran Terminal — Daftar Tabel & Jumlah Baris pada PostgreSQL `smart_building_dwh`** *(diambil pada **Senin, 30 November 2026, pukul 19:34 WIB**)*:
```text
        tabel        | baris 
---------------------+-------
 dim_location        |    10
 dim_device          |    30
 dim_time            |   220
 dim_alert_type      |     2
 fact_reading_hourly |  1710
 fact_alert          |     2
 dq_audit_log        |   141
 live_window_metrics |  2350
 live_alerts         |   678
(9 rows)
```
*(Selain 9 tabel domain di atas, database yang sama juga menyimpan tabel metadata internal Apache Airflow sehingga total keseluruhan di `information_schema.tables` berjumlah 51 tabel.)*

---

## 5. Bukti Progres Milestone (W1, W3, dan W5)

Sesuai ketentuan milestone pada `README.md`, `TOPIK-1.md` dan `RUBRIK.md`:

| Milestone | Item Pemeriksaan | Bukti Implementasi di Sistem |
|---|---|---|
| **W1 — Proposal** | Diagram arsitektur; daftar 30 perangkat & skema pesan; pembagian 4 peran; Varian A | Bab 2 & Bab 3 laporan ini; pembagian peran pada [`README.md`](./README.md) dan [`refleksi/`](./refleksi/). |
| **W3 — Checkpoint 1** | Simulator publish MQTT → Kafka; Spark streaming agregat windowed (1m & 15m); data mentah masuk MongoDB | `src/simulator/`, `src/bridge/`, `src/streaming/windowing.py`, dan `src/storage/raw_sink.py` (`db.raw_telemetry`). |
| **W5 — Checkpoint 2** | Airflow DAG jalankan ETL + DQ; Star Schema terisi; dashboard real-time & historis; tantangan signature berjalan | `src/dags/dag_hourly_etl.py`, `src/warehouse/hourly_etl.py`, `src/alerts/detector.py`, dan dashboard Grafana (`http://localhost:3000`). |

#### Bukti Konkret Checkpoint W3 *(diambil pada **Senin, 30 November 2026, pukul 19:35 WIB**)*:
1. **Simulator → MQTT → Bridge → Kafka**:
   ```text
   simulator-1  | 2026-11-30 19:35:30,193 [INFO] simulator: Simulator progress: step 40 | total generated: 1200 | total published: 1232 | dirty [out-of-range: 52, missing: 62, duplicate: 32, energy_drop: 5]
   bridge-1     | 2026-11-30 19:35:36,091 [INFO] mqtt-kafka-bridge: Bridge status: forwarded=1358, errors=0
   ```
2. **Data Mentah Masuk MongoDB (`raw-sink` → `smart_building.raw_telemetry`)**:
   ```text
   raw-sink-1   | 2026-11-30 19:35:39,850 [INFO] src.storage.raw_sink: Flushed batch of 42 raw telemetry records to MongoDB (total: 1394)
   Total dokumen di db.raw_telemetry: 106091
   ```
3. **Spark Streaming Agregat Windowed (1 Menit & 15 Menit) di `live_window_metrics`**:
   ```text
    window_duration | location_id | avg_kw | avg_occ |          updated_at
   -----------------+-------------+--------+---------+-------------------------------
    1 minute        | FLOOR-01    |   9.94 |     1.5 | 2026-11-30 19:35:50.886187+07
    1 minute        | FLOOR-06    |  12.31 |     1.4 | 2026-11-30 19:35:50.886187+07
    15 minutes      | FLOOR-01    |   9.95 |     1.4 | 2026-11-30 19:35:36.038337+07
   ```

#### Bukti Konkret Checkpoint W5 (Airflow `dag_hourly_etl` — *diambil pada **Senin, 30 November 2026, pukul 20:02 WIB** di `http://localhost:8080`*)
```text
State   | Dag Id         | Logical Date        | Run Id                              | Start Date (WIB)    | End Date (WIB)
--------+----------------+---------------------+-------------------------------------+---------------------+--------------------
success | dag_hourly_etl | 2026-11-30 19:00:00 | scheduled__2026-11-30T12:00:00+00   | 2026-11-30 20:00:00 | 2026-11-30 20:00:05
success | dag_hourly_etl | 2026-11-30 18:24:29 | manual__2026-11-30T11:24:29+00      | 2026-11-30 18:24:30 | 2026-11-30 18:24:36
success | dag_hourly_etl | 2026-11-30 18:00:00 | scheduled__2026-11-30T11:00:00+00   | 2026-11-30 19:00:00 | 2026-11-30 19:00:05
success | dag_hourly_etl | 2026-11-30 17:00:00 | scheduled__2026-11-30T10:00:00+00   | 2026-11-30 18:24:14 | 2026-11-30 18:24:23
```
*(Tercatat 7 eksekusi sukses berturut-turut: pemicu awal startup pada `18:24 WIB`, dilanjutkan jadwal otomatis `@hourly` tepat setiap pergantian jam pada **`19:00:00 WIB`** dan **`20:00:00 WIB`**.)*

![Status DAG Airflow](./src/assets/screenshot_airflow_dags.jpg)

---

## 6. Ringkasan Data Quality (Disisipkan vs Tertangkap)

Simulator menyisipkan **4 jenis data kotor** secara terkontrol (`P_OUT_OF_RANGE=0.05`, `P_MISSING=0.05`, `P_DUPLICATE=0.03`, `P_ENERGY_DROP=0.02`). Data diaudit baik secara *real-time* tiap 30 detik (`StreamingDQSink`) maupun pada *batch ETL* (`DataQualityInspector`).

**Rentang Waktu Sesi & Pengambilan Data Audit**:  
Waktu mulai penyalaan layanan Docker Compose diperiksa menggunakan perintah `docker inspect`:
```bash
docker inspect -f '{{.Name}} - Mulai: {{.State.StartedAt}}' $(docker compose ps -q)
```
```text
/pid-d-1a-postgres-1 - Mulai: 2026-11-30T11:18:15.306733829Z  (18:18:15 WIB)
/pid-d-1a-mysql-1    - Mulai: 2026-11-30T11:18:15.229239511Z  (18:18:15 WIB)
/pid-d-1a-mongodb-1  - Mulai: 2026-11-30T11:18:15.186537771Z  (18:18:15 WIB)
/pid-d-1a-grafana-1  - Mulai: 2026-11-30T11:18:15.339507744Z  (18:18:15 WIB)
/pid-d-1a-airflow-1  - Mulai: 2026-11-30T11:21:36.126627406Z  (18:21:36 WIB)
```
Data audit pada panel **Grafana Data Quality Audit & Pipeline Reliability (`http://localhost:3000`)** di bawah ini direkam pada **Senin, 30 November 2026, dari awal sesi (`18:18 WIB` / batch awal `18:24 WIB`) hingga batch terbaru pukul `19:37:04 WIB`**:

| Kategori Data Kotor | Mekanisme Deteksi & Penanganan | Total Tertangkap & Tercatat (Grafana Panel) |
|---|---|---|
| **Out-of-Range** (`voltage_v` = 0/999, `co2_ppm` = 10000, `supply_temp_c` = -20/95 °C) | Streaming: diisolasi ke Kafka `telemetry-quarantine`<br/>Batch: dibuang & dikarantina | **8.821** record |
| **Missing / Null** (`power_kw`, `supply_temp_c`, `people_count` = `null`) | Imputasi (*forward-fill* / rata-rata per perangkat) | **9.183** record |
| **Pesan Duplikat** (`device_id`, `timestamp` sama) | Deduplikasi Pandas (`keep='first'`) | **10.218** record |
| **Penurunan Kumulatif `energy_kwh`** (*Reset* / kesalahan meteran) | Deteksi delta negatif lintas-batch (`prior_max_energy`) & perbaikan | **32.762** record |
| **Total Keseluruhan** | **194.233** Ingested → **175.194** Clean (**90,2%** Success Rate) | **60.984** Dirty Detected (**50.622** Handled/Quarantined) |

*(Cuplikan batch terakhir yang terlihat pada tabel panel Grafana saat pengambilan gambar: `Batch Time = 2026-11-30 19:37:04`, `Ingested = 920`, `Out of Range = 30`, `Missing / Null = 41`, `Duplicate = 20`, `Energy Drop = 4`, `Clean = 870`, `Imputed = 44`.)*

![Panel Data Quality Grafana](./src/assets/screenshot_grafana_dq.png)

---

## 7. Hasil Tantangan Signature (Anomali $|z| > 3$ & Beban Puncak $> 450\text{ kW}$)

1. **Baseline Historis di MySQL (`baseline_hourly_consumption`)**: Menyimpan **480 profil** (10 lantai $\times$ 24 jam $\times$ 2 jenis hari: kerja/akhir pekan) serta batas kontrak daya **`450 kW`** pada tabel `power_contract`.
2. **Deteksi Anomali Energi ($|z| > 3$)**: Evaluasi *sliding window* 15 menit terhadap baseline lantai/jam/jenis hari.
3. **Deteksi Beban Puncak ($> 450\text{ kW}$)**: Penjumlahan daya seluruh 10 lantai dalam *window* 15 menit.

### 7.1 Deteksi Anomali Energi (`ENERGY_ANOMALY`, $|z| > 3$) — Kondisi Malam Hari

**Waktu Pengambilan Data**: Hasil berikut diambil langsung dari tabel PostgreSQL `live_alerts` pada **Senin, 30 November 2026 pukul 21:12 WIB (`2026-11-30 14:12 UTC`)**:

```sql
SELECT alert_code, severity, location_id, measured_value, threshold_value, z_score, alert_time
FROM live_alerts
ORDER BY created_at DESC LIMIT 1;
```

```text
   alert_code   | severity | location_id | measured_value | threshold_value | z_score |       alert_time
----------------+----------+-------------+----------------+-----------------+---------+------------------------
 ENERGY_ANOMALY | HIGH     | FLOOR-10    |          14.21 |           14.13 |    3.11 | 2026-11-30 19:59:00+07
(1 row)
```

Dengan *trigger* Spark **5 detik** dan *auto-refresh* Grafana **5 detik**, alert muncul di dashboard dalam **$< 15$ detik** (memenuhi batas maksimal 1 menit). Pada tangkapan layar yang diambil pukul **21:13 WIB**, tampak pula kondisi malam hari dengan total beban gedung **`120,62 kW`** (jauh di bawah batas kontrak `450 kW`), total akumulasi `671` alert, dan baris teratas banner alert menampilkan `ENERGY_ANOMALY | HIGH | FLOOR-10` pada `2026-11-30 19:59:00`.

![Alert Energy Anomaly Grafana](./src/assets/screenshot_grafana_energy_anomaly.jpg)

### 7.2 Deteksi Beban Puncak (`PEAK_DEMAND`, $> 450\text{ kW}$) — Kondisi Jam Kerja Aktif

**Waktu Pengambilan Data**: Hasil berikut diambil langsung dari tabel PostgreSQL `live_alerts` pada **Selasa, 1 Desember 2026 pukul 08:09 WIB (`2026-12-01 01:09 UTC`)** saat jam kerja kantor aktif (`08.00–17.00 WIB`):

```sql
SELECT alert_code, severity, location_id, measured_value, threshold_value, alert_time, message
FROM live_alerts
WHERE alert_code = 'PEAK_DEMAND'
ORDER BY alert_time DESC LIMIT 3;
```

```text
 alert_code  | severity | location_id | measured_value | threshold_value |       alert_time       |                                             message
-------------+----------+-------------+----------------+-----------------+------------------------+-------------------------------------------------------------------------------------------------
 PEAK_DEMAND | CRITICAL | BUILDING    |         461.87 |             450 | 2026-12-01 08:09:00+07 | Peak demand threshold exceeded: total building power 461.87 kW exceeds contract limit 450.00 kW
 PEAK_DEMAND | CRITICAL | BUILDING    |         461.87 |             450 | 2026-12-01 08:08:00+07 | Peak demand threshold exceeded: total building power 461.87 kW exceeds contract limit 450.00 kW
 PEAK_DEMAND | CRITICAL | BUILDING    |         461.87 |             450 | 2026-12-01 08:07:00+07 | Peak demand threshold exceeded: total building power 461.87 kW exceeds contract limit 450.00 kW
(3 rows)
```

*(Terbukti pada jendela evaluasi 15 menit di jam kerja pagi, total konsumsi kumulatif 10 lantai gedung mencapai **`461,87 kW`**, melampaui batas Kontrak Daya MySQL sebesar **`450,00 kW`** sebesar $+11,87\text{ kW}$, sehingga sistem langsung menerbitkan alert `CRITICAL` secara real-time. Pada tangkapan layar Grafana yang diambil pukul **08:10 WIB**, gauge beban gedung berada pada zona merah **`462,71 kW`** di atas garis batas `450 kW` dan baris teratas banner alert menampilkan `PEAK_DEMAND | CRITICAL | BUILDING` pada `2026-12-01 08:09:00`.)*

![Alert Peak Demand Grafana](./src/assets/screenshot_grafana_peak_demand.jpg)

---

## 8. Tiga Temuan Berbasis Data (*Data-Driven Insights*)

Seluruh kueri analitis dan tangkapan layar pada bab ini dieksekusi langsung terhadap PostgreSQL `smart_building_dwh` dan Grafana (`http://localhost:3000`) pada **Selasa, 1 Desember 2026 pukul 08:23–08:34 WIB** mencakup data historis 7 hari penuh:

### Temuan 1: Perbandingan Pola Konsumsi Jam Kerja Aktif vs Malam Hari *(Diambil pada **Selasa, 1 Desember 2026 pukul 08:23 WIB**)*
```sql
SELECT
  CASE
    WHEN t.hour BETWEEN 8 AND 17 THEN '1. Jam Kerja Aktif (08-17)'
    ELSE '2. Malam / Luar Jam Kerja (18-07)'
  END AS kondisi,
  COUNT(*) AS baris,
  ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw,
  ROUND(AVG(f.avg_occupancy)::numeric, 1) AS rata_okupansi,
  ROUND(AVG(f.kwh_per_person)::numeric, 4) AS rata_kwh_per_orang
FROM fact_reading_hourly f
JOIN dim_time t ON f.time_key = t.time_key
WHERE NOT t.is_weekend
  AND f.avg_power_kw IS NOT NULL
GROUP BY kondisi
ORDER BY kondisi;
```
**Output Aktual:**

| Kondisi Operasional | Jumlah Baris | Rata-rata Daya (`avg_power_kw`) | Rata-rata Okupansi | Rasio `kwh_per_person` |
|---|---|---|---|---|
| **1. Jam Kerja Aktif (`08–17`)** | 500 | **42,96 kW** | **42,2 orang** | **1,0897 kWh/orang** |
| **2. Malam / Luar Jam Kerja (`18–07`)** | 700 | **13,09 kW** | **4,4 orang** | **5,9504 kWh/orang** |

**Analisis & Bukti Silang *Real-Time***:
* Pada jam kerja aktif (`08–17`), rata-rata konsumsi per lantai melonjak **3,28× lipat** (`42,96 kW` vs `13,09 kW`) seiring hadirnya rata-rata `42,2` okupan per lantai. Kondisi ini juga terkonfirmasi secara visual pada *screenshot* Grafana pagi hari (`08:10 WIB`, [`screenshot_grafana_peak_demand.jpg`](./src/assets/screenshot_grafana_peak_demand.jpg)) saat total beban gedung mencapai **`462,71 kW`** (suhu *supply* HVAC `19,4 °C`), dibandingkan kondisi malam hari (`21:13 WIB`, [`screenshot_grafana_energy_anomaly.jpg`](./src/assets/screenshot_grafana_energy_anomaly.jpg)) yang hanya **`120,62 kW`** (suhu `25,6 °C`, HVAC `OFF`).
* Sebaliknya, pada malam hari rasio **`kwh_per_person` melonjak 5,46× lipat** (dari `1,0897` menjadi `5,9504 kWh/orang`), membuktikan adanya *base/phantom load* yang tetap menyala saat okupansi sangat rendah (`4,4` orang). Penerapan *occupancy-driven auto cut-off* di luar jam kerja direkomendasikan untuk memangkas pemborosan ini.

### Temuan 2: Identifikasi Lantai Paling Boros Selama 7 Hari *(Diambil pada **Selasa, 1 Desember 2026 pukul 08:29 WIB**)*
```sql
SELECT l.location_id AS lantai,
       ROUND(SUM(f.energy_kwh_delta)::numeric, 2) AS total_kwh,
       ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw
FROM fact_reading_hourly f
JOIN dim_location l ON f.location_key = l.location_key
WHERE f.energy_kwh_delta IS NOT NULL
GROUP BY l.location_id
ORDER BY rata_daya_kw DESC;
```
**Output Aktual:**
```text
  lantai  | total_kwh | rata_daya_kw
----------+-----------+--------------
 FLOOR-10 |   4463.75 |        26.57
 FLOOR-09 |   4268.25 |        25.41
 FLOOR-08 |   4090.61 |        24.35
 FLOOR-07 |   3905.92 |        23.25
 FLOOR-06 |   3735.90 |        22.24
 FLOOR-05 |   3572.30 |        21.26
 FLOOR-04 |   3422.94 |        20.37
 FLOOR-03 |   3213.39 |        19.13
 FLOOR-02 |   3055.52 |        18.19
 FLOOR-01 |   2879.28 |        17.14
(10 rows)
```
**Analisis**: **`FLOOR-10`** secara konsisten menjadi lantai paling boros selama 7 hari dengan total konsumsi **`4.463,75 kWh`** (rata-rata **`26,57 kW`**), **55,0% lebih tinggi** dibandingkan `FLOOR-01` yang hanya **`2.879,28 kWh`** (rata-rata **`17,14 kW`**). Pola peningkatan linear dari lantai 1 hingga lantai 10 terkonfirmasi identik pada panel *Bar Chart* Grafana di bawah ini, sehingga audit efisiensi HVAC dan beban ruang perlu diprioritaskan mulai dari lantai teratas (`FLOOR-10` dan `FLOOR-09`).

![Perbandingan Konsumsi 7 Hari Antar Lantai Grafana](./src/assets/screenshot_grafana_floor_comparison.jpg)

### Temuan 3: Jam Puncak Konsumsi & Beban Gedung *(Diambil pada **Selasa, 1 Desember 2026 pukul 08:34 WIB**)*
```sql
SELECT t.hour AS jam_wib,
       ROUND(SUM(f.energy_kwh_delta)::numeric, 2) AS total_kwh,
       ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw
FROM fact_reading_hourly f
JOIN dim_time t ON f.time_key = t.time_key
WHERE f.energy_kwh_delta IS NOT NULL
GROUP BY t.hour
ORDER BY rata_daya_kw DESC LIMIT 5;
```
**Output Aktual:**
```text
 jam_wib | total_kwh | rata_daya_kw
---------+-----------+--------------
      18 |   2519.40 |        35.99
       9 |   2509.41 |        35.85
      13 |   2505.74 |        35.80
      15 |   2504.26 |        35.78
      10 |   2503.91 |        35.77
(5 rows)
```
**Analisis**: Konsumsi energi gedung mencapai puncaknya pada rentang jam operasional **09.00–18.00 WIB**, dengan puncak tertinggi pada **pukul 18.00 WIB (`35,99 kW`, total `2.519,40 kWh`)**, disusul **pukul 09.00 WIB (`35,85 kW`)** dan **13.00–15.00 WIB (`35,78–35,80 kW`)**. Pada panel *Hourly Peak Consumption Heatmap Matrix* Grafana di bawah ini terlihat sangat jelas transisi daya tinggi pada jam `18` (`27,8 kW` di `FLOOR-01` hingga `44,0 kW` di `FLOOR-10`) yang langsung turun drastis begitu memasuki jam `19` (`7,76–9,53 kW`). Rekomendasi bagi pengelola gedung adalah menjadwalkan *pre-cooling* HVAC sebelum pukul 08.30 dan penjadwalan bertahap (*staggered load*) pada jam sibuk serta penonaktifan otomatis tepat pukul 18.00 WIB untuk mencegah penalti kontrak 450 kW.

![Hourly Peak Consumption Heatmap Matrix Grafana](./src/assets/screenshot_grafana_olap_heatmap.jpg)

---

## 9. Pengujian Otomatis & Reprodusibilitas

* **Automated Test Suite (`pytest src/tests -v`)**: **63 passed** dalam 39,64 detik (mencakup unit test simulator, injector 4 jenis data kotor, bridge, MongoDB store, Spark validation/windowing, anomaly detector, DQ inspector, hourly ETL, Grafana SQL, dan verifikasi *zero-manual* `docker-compose.yml`).
* **Reprodusibilitas**: Seluruh kredensial contoh berada di [`src/.env.example`](./src/.env.example), volume database dan virtual environment dikecualikan melalui [`.gitignore`](./.gitignore), dan seluruh layanan berjalan otomatis dengan `docker compose up -d --build`.

---

## 10. Pernyataan Penggunaan AI Generatif (*Generative AI Disclosure*)

Sesuai ketentuan integritas akademik pada `README.md`, `TOPIK-1.md` dan `RUBRIK.md`:
* **Alat yang Digunakan**: Asisten AI Generatif (*Agentic AI Coding Assistant*) menggunakan Antigravity Gemini 4 Hydrogen.
* **Bagian yang Dibantu**: Grilling with docs, Pembuatan specs, Pembuatan tickets, Implementasi sistem meliputi perancangan struktur modul, penyusunan skrip `docker-compose.yml` dan *auto-provisioning* Grafana/Airflow, penyusunan *unit/integration tests* Pytest, serta sinkronisasi dokumentasi (laporan dan slide ppt).
* **Bagian Mandiri Mahasiswa**: Pemahaman domain masalah topik, validasi parameter simulasi 30 perangkat, verifikasi langsung query SQL dan log kontainer pada lingkungan lokal, pengambilan *screenshot* demo, v&v bukti dari keseluruhan core stack, serta penyusunan refleksi individu masing-masing anggota.
