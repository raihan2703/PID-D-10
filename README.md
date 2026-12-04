# Smart Building Energy Monitoring & Streaming Data Platform

**Mata Kuliah**: Pengolahan dan Integrasi Data (PID)  
**Kelompok**: 10 - PID-D-10  
**Topik**: Topik 1 Varian A — Smart Building Energy (Gedung Perkantoran 10 Lantai)  

---

## 1. Anggota Kelompok

* **Boyjes Sam Domu Situngkir (245150300111040)** — *Ingestion & Streaming*
* **Lutfi Maulana (245150301111021)** — *Storage & Warehouse*
* **Muhammad Raihan Aqeela Akbar (245150301111002)** — *Orchestration & Data Quality*
* **Akhtar Kael (245150300111036)** — *Dashboard & Integration*

*(Catatan: Berkas refleksi masing-masing anggota tersedia pada folder [`refleksi/`](./refleksi/).)*

---

## 2. Deskripsi Singkat Sistem

**Smart Building Energy Monitoring & Streaming Data Platform** adalah sistem siber-fisik *end-to-end* untuk memantau konsumsi energi listrik, operasional HVAC, dan okupansi gedung perkantoran 10 lantai (30 perangkat IoT: 10 Smart Meter, 10 HVAC, dan 10 Sensor Okupansi).

Sistem menerapkan arsitektur *Lambda* secara lokal melalui Docker Compose:
1. **Jalur Real-Time (Streaming)**: Simulator Python mengirim telemetri JSON ke Mosquitto MQTT → diteruskan oleh Bridge ke Apache Kafka → diproses oleh Spark Structured Streaming dalam *sliding window* 1 menit dan 15 menit untuk menghitung KPI (`avg_power_kw`, `kwh_per_person`), mendeteksi anomali energi lantai ($|z| > 3$ terhadap *baseline* historis di MySQL), mendeteksi pelanggaran beban puncak gedung ($> 450\text{ kW}$), mengisolasi data kotor ke topik karantina, serta mencatat audit Data Quality secara berkala.
2. **Jalur Historis (Batch Warehouse)**: Seluruh pesan mentah diarsipkan ke MongoDB → diolah oleh Pandas ETL yang diorkestrasi Apache Airflow (`@hourly` dan `@daily`) untuk pembersihan data kotor (*out-of-range*, *null*, *duplicate*, dan *energy drop*) → dimuat ke Star Schema PostgreSQL (`fact_reading_hourly`, `fact_alert`, dan tabel dimensi) → divisualisasikan pada **Dashboard Grafana** tanpa perlu login.

---

## 3. Struktur Direktori

```text
PID-D-10/
├── docker-compose.yml       # Orkestrasi seluruh layanan (jalan dengan `docker compose up -d --build`)
├── README.md                # Dokumentasi langkah menjalankan & panduan pengujian per peran
├── laporan.md               # Arsitektur, skema, temuan data quality, analisis, & pernyataan AI
├── slides.pdf               # Slide presentasi proyek
├── video-demo.link          # Tautan video demo sistem
├── refleksi/                # Berkas refleksi individu per anggota kelompok
└── src/                     # Seluruh kode sumber pipeline & konfigurasi
    ├── .env.example         # Contoh konfigurasi kredensial & variabel lingkungan
    ├── simulator/           # Pembangkit telemetri IoT & injeksi 4 jenis data kotor
    ├── bridge/              # Worker penerus MQTT → Apache Kafka
    ├── spark/               # Wrapper entrypoint PySpark Streaming
    ├── streaming/           # Windowing 1m/15m, validasi, & live sink PostgreSQL
    ├── alerts/              # Detektor anomali Z-score |z| > 3 & beban puncak > 450 kW
    ├── storage/             # Pengarsip raw telemetry Kafka → MongoDB
    ├── warehouse/           # Batch ETL Pandas, Data Quality Inspector, & Star Schema loader
    ├── dags/                # Airflow DAGs (`dag_hourly_etl` & `dag_daily_baseline`)
    ├── dashboard/           # Auto-provisioning datasource & JSON dashboard Grafana
    ├── sql/                 # Skrip DDL & seed awal MySQL serta PostgreSQL
    ├── config/              # Konfigurasi Mosquitto & auto-init entrypoint Airflow
    ├── scripts/             # Skrip bootstrap & backfill historis 7 hari
    ├── tests/               # 63 pengujian otomatis (unit, integrasi, e2e)
    ├── Dockerfile           # Base image layanan Python & PySpark
    ├── Dockerfile.airflow   # Custom image Airflow dengan dependensi pymongo & pymysql
    ├── requirements.txt     # Daftar library Python
    └── pytest.ini           # Konfigurasi pytest
```

---

## 4. Langkah Menjalankan Sistem dari Nol

### Prasyarat di Laptop Penguji / Dosen
* **Git**
* **Docker Engine** $\ge 24.0$ (atau **Docker Desktop** untuk Windows/Mac)
* **Docker Compose v2** $\ge 2.20$
* Port yang tersedia: `1883` (MQTT), `2181` (Zookeeper), `3000` (Grafana), `3306` (MySQL), `5432` (PostgreSQL), `8080` (Airflow), `9092` (Kafka), `27017` (MongoDB).

### Langkah 1: Clone Repositori & Masuk ke Folder Proyek

**Windows (PowerShell):**
```powershell
git clone https://github.com/raihan2703/PID-D-10 [path-to-your-destination-folder]
cd "[path-to-your-destination-folder]"
```

**Mac / Linux (Terminal):**
```bash
git clone https://github.com/raihan2703/PID-D-10 [path-to-your-destination-folder]
cd "[path-to-your-destination-folder]"
```

### Langkah 2: Jalankan Seluruh Sistem dengan Satu Perintah
*(Tidak perlu mengatur `.env` manual atau menginstal library secara terpisah; seluruh skema database, 7 hari data historis, Airflow dependencies, dan Grafana dashboard sudah terkonfigurasi otomatis.)*

**Windows (PowerShell) & Mac / Linux (Terminal):**
```bash
docker compose up -d --build
```
> **Catatan Otomatisasi**:
> * Kontainer `init-setup` otomatis mengisi 7 hari data historis ke MongoDB, Star Schema PostgreSQL, serta 480 profil baseline dan kontrak daya 450 kW di MySQL.
> * Kontainer `airflow` otomatis mengaktifkan (`unpause`) dan memicu eksekusi awal `dag_hourly_etl`.
> * Tunggu sekitar **45–60 detik** agar Spark Streaming dan Airflow menyelesaikan inisialisasi awal.

### Langkah 3: Verifikasi Seluruh Layanan Aktif

**Windows (PowerShell) & Mac / Linux (Terminal):**
```bash
docker compose ps
```
Pastikan seluruh kontainer inti (`zookeeper`, `kafka`, `mosquitto`, `mongodb`, `mysql`, `postgres`, `simulator`, `bridge`, `raw-sink`, `spark-streaming`, `airflow`, `grafana`) berstatus **Up / Running (healthy)**, dan `init-setup` berstatus **Exited (0)**.

### Langkah 4: Buka Dashboard Grafana (Tanpa Login)
Buka browser dan kunjungi:
* **Grafana Dashboard**: **`http://localhost:3000`** *(langsung tampil ke dashboard tanpa halaman login)*
* **Apache Airflow UI** *(opsional)*: **`http://localhost:8080`** *(langsung tampil tanpa halaman login)*

---

## 5. Pengujian Core Stack Berdasarkan Pembagian Peran (*Role*)

Seluruh perintah di bawah ini dijalankan dari direktori proyek `PID-D-10` setelah seluruh kontainer berjalan (`docker compose up -d --build`).

---
**Notes: Seluruh nama container adalah pid-d-1a karena berhubungan dengan topik 1 varian A - Kelompok 10**
---

### Peran 1: *Ingestion & Streaming* — Anggota 1 (13521001)

#### 1. Bagian Simulator IoT & Injeksi Data Kotor
Bagian ini merupakan aspek pemenuhan dari core stack **"Simulator"** terhadap role/peran **"Ingestion & Streaming"** yang membangkitkan data telemetri dari 30 perangkat (10 Smart Meter, 10 HVAC, 10 Sensor Okupansi) dengan laju 1 pesan/detik per perangkat, pola harian siang/malam realistis, serta menyisipkan 4 jenis data kotor (*out-of-range*, *missing/null*, *duplicate*, dan *energy_drop*) ke broker MQTT Mosquitto.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose logs --tail 5 simulator
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose logs --tail 5 simulator
  ```
* **Output yang Akan Keluar:**
  ```text
  simulator-1  | 2026-11-26 16:43:27,097 [INFO] simulator: Simulator progress: step 1720 | total generated: 51600 | total published: 53205 | dirty [out-of-range: 2546, missing: 2577, duplicate: 1605, energy_drop: 335]
  simulator-1  | 2026-11-26 16:43:37,153 [INFO] simulator: Simulator progress: step 1730 | total generated: 51900 | total published: 53512 | dirty [out-of-range: 2563, missing: 2590, duplicate: 1612, energy_drop: 338]
  ```

#### 2. Bagian Ingestion (MQTT Broker → Bridge → Apache Kafka)
Bagian ini merupakan aspek pemenuhan dari core stack **"Ingestion (MQTT → Kafka Bridge)"** terhadap role/peran **"Ingestion & Streaming"** yang meneruskan seluruh pesan JSON berformat kontrak (`device_id`, `device_type`, `location_id`, `timestamp`, `data`) dari topik MQTT `building/#` ke topik Apache Kafka `building-telemetry` secara *real-time*.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose logs --tail 3 bridge
  docker compose exec kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic building-telemetry --max-messages 1 --timeout-ms 5000 | ForEach-Object { if ($_ -match '^\{') { $j = $_ | ConvertFrom-Json; $j.timestamp = ([datetimeoffset]$j.timestamp).ToOffset([timespan]::FromHours(7)).ToString("yyyy-MM-ddTHH:mm:ss+07:00"); $j | ConvertTo-Json -Compress } else { $_ } }
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose logs --tail 3 bridge
  docker compose exec kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic building-telemetry --max-messages 1 --timeout-ms 5000
  ```
* **Output yang Akan Keluar:**
  ```text
  bridge-1  | 2026-11-26 16:44:03,872 [INFO] mqtt-kafka-bridge: Bridge status: forwarded=49534, errors=0
  {"device_id":"MTR-F03","device_type":"smart_meter","location_id":"FLOOR-03","timestamp":"2026-11-26T09:43:00Z","data":{"power_kw":42.7,"energy_kwh":18234.5,"voltage_v":221.4}}
  ```

#### 3. Bagian Stream Processing (Spark Structured Streaming: Window 1m/15m & Alert Signature)
Bagian ini merupakan aspek pemenuhan dari core stack **"Stream processing"** terhadap role/peran **"Ingestion & Streaming"** yang mengagregasi aliran data bersih dalam *sliding window* 1 menit dan 15 menit (termasuk rasio `kwh_per_person`), serta mendeteksi tantangan signature secara *real-time* ($|z| > 3$ terhadap *baseline* MySQL dan total beban gedung $> 450\text{ kW}$) dengan latensi di bawah 1 menit ke tabel `live_window_metrics` dan `live_alerts`.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose logs --tail 5 spark-streaming
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT window_duration, location_id, ROUND(avg_power_kw::numeric, 2) AS avg_kw, ROUND(kwh_per_person::numeric, 2) AS kwh_per_orang, updated_at FROM live_window_metrics ORDER BY updated_at DESC LIMIT 4;"
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT alert_code, severity, location_id, measured_value, threshold_value, z_score, alert_time FROM live_alerts ORDER BY created_at DESC LIMIT 4;"
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose logs --tail 5 spark-streaming
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c 'SELECT window_duration, location_id, ROUND(avg_power_kw::numeric, 2) AS avg_kw, ROUND(kwh_per_person::numeric, 2) AS kwh_per_orang, updated_at FROM live_window_metrics ORDER BY updated_at DESC LIMIT 4;'
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c 'SELECT alert_code, severity, location_id, measured_value, threshold_value, z_score, alert_time FROM live_alerts ORDER BY created_at DESC LIMIT 4;'
  ```
* **Output yang Akan Keluar:**
  ```text
  spark-streaming-1  | 🚨 [Live Alert Detected] ENERGY_ANOMALY on FLOOR-06: Energy anomaly detected on FLOOR-06: measured 50.40 kW (|z|=7.92 > 3.0, baseline μ=44.30, σ=0.77) with occupancy=80.0
  spark-streaming-1  | 🚨 [Live Alert Detected] PEAK_DEMAND on BUILDING: Peak demand threshold exceeded: total building power 475.28 kW exceeds contract limit 450.00 kW

   window_duration | location_id | avg_kw | kwh_per_orang |          updated_at
  -----------------+-------------+--------+---------------+-------------------------------
   1 minute        | FLOOR-01    |  49.38 |        122.31 | 2026-11-26 16:44:05.713912+07
   15 minutes      | FLOOR-01    |  49.35 |        122.74 | 2026-11-26 16:44:05.713912+07

     alert_code   | severity | location_id | measured_value | threshold_value | z_score |       alert_time
  ----------------+----------+-------------+----------------+-----------------+---------+------------------------
   PEAK_DEMAND    | CRITICAL | BUILDING    |         500.14 |             450 |         | 2026-11-26 16:15:00+07
   ENERGY_ANOMALY | CRITICAL | FLOOR-06    |          50.40 |           46.61 |    7.92 | 2026-11-26 16:15:00+07
  ```

---

### Peran 2: *Storage & Warehouse* — Anggota 2 (13521002)

#### 4. Bagian Raw Storage (MongoDB)
Bagian ini merupakan aspek pemenuhan dari core stack **"Raw storage"** terhadap role/peran **"Storage & Warehouse"** yang mengarsipkan seluruh pesan JSON mentah dari Kafka ke koleksi `raw_telemetry` di MongoDB tanpa modifikasi untuk keperluan jejak audit dan sumber pemrosesan Batch ETL.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose logs --tail 3 raw-sink
  docker compose exec mongodb mongosh smart_building --quiet --eval "print('Total Raw Docs:', db.raw_telemetry.countDocuments()); print('Unique Devices:', db.raw_telemetry.distinct('device_id').length); printjson(db.raw_telemetry.findOne({}, {_id: 0}))"
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose logs --tail 3 raw-sink
  docker compose exec mongodb mongosh smart_building --quiet --eval 'print("Total Raw Docs:", db.raw_telemetry.countDocuments()); print("Unique Devices:", db.raw_telemetry.distinct("device_id").length); printjson(db.raw_telemetry.findOne({}, {_id: 0}))'
  ```
* **Output yang Akan Keluar:**
  ```text
  raw-sink-1  | 2026-11-26 16:44:08,297 [INFO] src.storage.raw_sink: Flushed batch of 50 raw telemetry records to MongoDB (total: 49493)
  Total Raw Docs: 49493
  Unique Devices: 30
  {
    device_id: 'MTR-F01',
    device_type: 'smart_meter',
    location_id: 'FLOOR-01',
    timestamp: '2026-11-26T09:14:59Z',
    data: { power_kw: 8.5, energy_kwh: 10500, voltage_v: 220 }
  }
  ```

#### 5. Bagian Master Data (MySQL)
Bagian ini merupakan aspek pemenuhan dari core stack **"Master data"** terhadap role/peran **"Storage & Warehouse"** yang menyimpan data referensi ambang batas Kontrak Daya (`power_contract` = 450 kW) serta 480 profil *baseline* statistik konsumsi energi (`mean_power_kw`, `stddev_power_kw`) untuk setiap lantai, jam (0–23), dan jenis hari (kerja/akhir pekan).

* **Command (Windows PowerShell):**
  ```powershell
  docker compose exec mysql mysql -u smart_user -psmart_password smart_building_master -e "SELECT contract_id, contract_limit_kw, description FROM power_contract; SELECT COUNT(*) AS total_baseline_profiles FROM baseline_hourly_consumption; SELECT location_id, hour, is_weekend, mean_power_kw, stddev_power_kw FROM baseline_hourly_consumption WHERE location_id = 'FLOOR-03' AND hour IN (2, 10) ORDER BY is_weekend, hour;"
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose exec mysql mysql -u smart_user -psmart_password smart_building_master -e "SELECT contract_id, contract_limit_kw, description FROM power_contract; SELECT COUNT(*) AS total_baseline_profiles FROM baseline_hourly_consumption; SELECT location_id, hour, is_weekend, mean_power_kw, stddev_power_kw FROM baseline_hourly_consumption WHERE location_id = 'FLOOR-03' AND hour IN (2, 10) ORDER BY is_weekend, hour;"
  ```
* **Output yang Akan Keluar:**
  ```text
  +---------------------------+-------------------+-----------------------------------------+
  | contract_id               | contract_limit_kw | description                             |
  +---------------------------+-------------------+-----------------------------------------+
  | DEFAULT_BUILDING_CONTRACT |               450 | Building peak demand threshold contract |
  +---------------------------+-------------------+-----------------------------------------+
  +-------------------------+
  | total_baseline_profiles |
  +-------------------------+
  |                     480 |
  +-------------------------+
  +-------------+------+------------+---------------+-----------------+
  | location_id | hour | is_weekend | mean_power_kw | stddev_power_kw |
  +-------------+------+------------+---------------+-----------------+
  | FLOOR-03    |    2 |          0 |          9.54 |            0.71 |
  | FLOOR-03    |   10 |          0 |         37.63 |            1.39 |
  | FLOOR-03    |    2 |          1 |          7.28 |            0.57 |
  | FLOOR-03    |   10 |          1 |         16.52 |            0.57 |
  +-------------+------+------------+---------------+-----------------+
  ```

#### 6. Bagian Data Warehouse (PostgreSQL Star Schema & Query Analitik 7 Hari)
Bagian ini merupakan aspek pemenuhan dari core stack **"Data warehouse"** terhadap role/peran **"Storage & Warehouse"** yang mengimplementasikan Star Schema (`fact_reading_hourly`, `fact_alert`, `dim_device`, `dim_location`, `dim_time`, `dim_alert_type`) dan mampu menjawab lokasi paling boros serta jam puncak konsumsi selama 7 hari.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT 'dim_location' AS tabel, COUNT(*) AS baris FROM dim_location UNION ALL SELECT 'dim_device', COUNT(*) FROM dim_device UNION ALL SELECT 'dim_time', COUNT(*) FROM dim_time UNION ALL SELECT 'dim_alert_type', COUNT(*) FROM dim_alert_type UNION ALL SELECT 'fact_reading_hourly', COUNT(*) FROM fact_reading_hourly UNION ALL SELECT 'fact_alert', COUNT(*) FROM fact_alert;"
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT l.location_id, ROUND(SUM(f.energy_kwh_delta)::numeric, 2) AS total_kwh, ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw FROM fact_reading_hourly f JOIN dim_location l ON f.location_key = l.location_key GROUP BY l.location_id ORDER BY total_kwh DESC LIMIT 5;"
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT t.hour, ROUND(SUM(f.energy_kwh_delta)::numeric, 2) AS total_kwh, ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw FROM fact_reading_hourly f JOIN dim_time t ON f.time_key = t.time_key GROUP BY t.hour ORDER BY total_kwh DESC LIMIT 5;"
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT 'dim_location' AS tabel, COUNT(*) AS baris FROM dim_location UNION ALL SELECT 'dim_device', COUNT(*) FROM dim_device UNION ALL SELECT 'dim_time', COUNT(*) FROM dim_time UNION ALL SELECT 'dim_alert_type', COUNT(*) FROM dim_alert_type UNION ALL SELECT 'fact_reading_hourly', COUNT(*) FROM fact_reading_hourly UNION ALL SELECT 'fact_alert', COUNT(*) FROM fact_alert;"
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT l.location_id, ROUND(SUM(f.energy_kwh_delta)::numeric, 2) AS total_kwh, ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw FROM fact_reading_hourly f JOIN dim_location l ON f.location_key = l.location_key GROUP BY l.location_id ORDER BY total_kwh DESC LIMIT 5;"
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT t.hour, ROUND(SUM(f.energy_kwh_delta)::numeric, 2) AS total_kwh, ROUND(AVG(f.avg_power_kw)::numeric, 2) AS rata_daya_kw FROM fact_reading_hourly f JOIN dim_time t ON f.time_key = t.time_key GROUP BY t.hour ORDER BY total_kwh DESC LIMIT 5;"
  ```
* **Output yang Akan Keluar:**
  ```text
          tabel        | baris
  ---------------------+-------
   dim_location        |    10
   dim_device          |    30
   dim_time            |   219
   dim_alert_type      |     2
   fact_reading_hourly |  1710
   fact_alert          |     2

   location_id | total_kwh | rata_daya_kw
  -------------+-----------+--------------
   FLOOR-10    |   4446.76 |        26.47
   FLOOR-09    |   4283.34 |        25.50
   FLOOR-08    |   4083.13 |        24.30

   hour | total_kwh | rata_daya_kw
  ------+-----------+--------------
     12 |   2518.15 |        35.97
     18 |   2515.57 |        35.94
     15 |   2510.18 |        35.86
  ```

---

### Peran 3: *Orchestration & Data Quality* — Anggota 3 (13521003)

#### 7. Bagian Batch ETL & Data Quality (Pandas DQ Inspector + Karantina Kafka)
Bagian ini merupakan aspek pemenuhan dari core stack **"Batch ETL"** terhadap role/peran **"Orchestration & Data Quality"** yang memeriksa, melaporkan, mengimputasi nilai `null`/`energy_drop`, menghapus duplikat, serta mengkarantina nilai mustahil (`voltage_v` = 0/999, `co2_ppm` = 10000, `supply_temp_c` = -20/95 °C) ke topik Kafka `telemetry-quarantine` dan tabel audit `dq_audit_log`.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT batch_time, total_records_ingested, out_of_range_count, missing_null_count, duplicate_count, energy_drop_count, clean_records_count, imputed_records_count, quarantined_records_count FROM dq_audit_log ORDER BY id DESC LIMIT 3;"
  docker compose exec kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic telemetry-quarantine --max-messages 2 --timeout-ms 15000 | ForEach-Object { if ($_ -match '^\{') { $j = $_ | ConvertFrom-Json; $j.timestamp = ([datetimeoffset]$j.timestamp).ToOffset([timespan]::FromHours(7)).ToString("yyyy-MM-ddTHH:mm:ss+07:00"); $j | ConvertTo-Json -Compress } else { $_ } }
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT batch_time, total_records_ingested, out_of_range_count, missing_null_count, duplicate_count, energy_drop_count, clean_records_count, imputed_records_count, quarantined_records_count FROM dq_audit_log ORDER BY id DESC LIMIT 3;"
  docker compose exec kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic telemetry-quarantine --from-beginning --max-messages 2 --timeout-ms 5000
  ```
* **Output yang Akan Keluar:**
  ```text
            batch_time           | total_records_ingested | out_of_range_count | missing_null_count | duplicate_count | energy_drop_count | clean_records_count | imputed_records_count | quarantined_records_count
  -------------------------------+------------------------+--------------------+--------------------+-----------------+-------------------+---------------------+-----------------------+---------------------------
   2026-11-26 16:34:05.52528+07  |                  32889 |               1544 |               1578 |            1007 |               199 |               30338 |                  1752 |                      1544
   2026-11-26 16:34:00.161849+07 |                    832 |                 41 |                 38 |              24 |                 6 |                 769 |                    54 |                        41

  {"device_id":"OCC-F03","device_type":"occupancy","location_id":"FLOOR-03","timestamp":"2026-11-26T09:14:59Z","data":{"people_count":91,"co2_ppm":10000.0}}
  ```

#### 8. Bagian Orkestrasi Pipeline (Apache Airflow DAGs)
Bagian ini merupakan aspek pemenuhan dari core stack **"Orkestrasi"** terhadap role/peran **"Orchestration & Data Quality"** yang menjadwalkan dan mengeksekusi pipeline ETL jam-an (`dag_hourly_etl`, `@hourly`) dari MongoDB ke PostgreSQL Star Schema serta rekalkulasi *rolling baseline* 7 hari (`dag_daily_baseline`, `@daily`) ke MySQL.

* **Command (Windows PowerShell):**
  ```powershell
  docker compose exec airflow airflow dags list
  docker compose exec postgres psql -U postgres -d smart_building_dwh -P pager=off -c "SELECT dag_id, run_id, state, (execution_date AT TIME ZONE 'Asia/Jakarta') AS exec_wib, (start_date AT TIME ZONE 'Asia/Jakarta') AS start_wib, (end_date AT TIME ZONE 'Asia/Jakarta') AS end_wib FROM dag_run WHERE dag_id = 'dag_hourly_etl' ORDER BY execution_date DESC LIMIT 8;"
  ```
* **Command (Mac / Linux):**
  ```bash
  docker compose exec airflow airflow dags list
  docker compose exec airflow airflow dags list-runs -d dag_hourly_etl
  ```
* **Output yang Akan Keluar:**
  ```text
  dag_id             | filepath              | owner            | paused
  ===================+=======================+==================+=======
  dag_daily_baseline | dag_daily_baseline.py | data-engineering | False
  dag_hourly_etl     | dag_hourly_etl.py     | data-engineering | False

  dag_id         | run_id                           | state   | start_date                 | end_date
  ===============+==================================+=========+============================+============================
  dag_hourly_etl | manual__2026-11-26T10:12:17+0000 | success | 2026-11-26T10:12:17+00:00  | 2026-11-26T10:12:27+00:00
  ```
  *(Bukti visual Airflow dapat dilihat pula langsung pada browser di `http://localhost:8080` tanpa perlu login.)*

#### Alternatif untuk menguji seluruh aspek (ada 64 test) dengan cara menjalankan perintah berikut: ####
```powershell
 docker compose exec simulator pytest src/tests -v
```
---

### Peran 4: *Dashboard & Integration* — Anggota 4 (13521004)

#### 9. Bagian Dashboard Grafana & Integrasi End-to-End (Tanpa Login)
Bagian ini merupakan aspek pemenuhan dari core stack **"Dashboard"** terhadap role/peran **"Dashboard & Integration"** yang menyediakan visualisasi terpadu real-time dan historis pada Grafana (auto-provisioned, tanpa halaman login di `http://localhost:3000`, *auto-refresh* setiap 5 detik) serta memastikan integrasi seluruh layanan di Docker Compose.

* **Command (Windows PowerShell):**
  ```powershell
  curl.exe -s http://localhost:3000/api/health
  curl.exe -s http://localhost:3000/api/datasources
  curl.exe -s http://localhost:3000/api/search
  ```
* **Command (Mac / Linux):**
  ```bash
  curl -s http://localhost:3000/api/health
  curl -s http://localhost:3000/api/datasources
  curl -s http://localhost:3000/api/search
  ```
* **Output yang Akan Keluar:**
  ```json
  { "commit": "03f502a94d17f7dc4e6c34acdf8428aedd986e4c", "database": "ok", "version": "10.4.0" }
  [{"id":2,"uid":"mysql-master","name":"MySQL", ...}, {"id":1,"uid":"postgres-dwh","name":"PostgreSQL", ...}]
  [{"id":1,"uid":"smart-building-unified","title":"Smart Building Energy - Unified Monitoring Dashboard","url":"/d/smart-building-unified/smart-building-energy-unified-monitoring-dashboard"}]
  ```
* **Bukti Visual (Grafana di `http://localhost:3000`):**
  Saat dibuka di browser tanpa memasukkan username/password, layar langsung menampilkan **8 panel terpadu**:
  1. **Real-Time Floor Power Consumption (1m Window)**: Grafik daya per lantai *real-time*.
  2. **Live Building Total Demand vs 450 kW Contract Limit**: Grafik total daya gedung dengan garis batas merah 450 kW.
  3. **Live Anomaly & Alert Feed**: Tabel alert real-time `ENERGY_ANOMALY` ($|z| > 3$) dan `PEAK_DEMAND` ($> 450\text{ kW}$).
  4. **Data Quality & Cleansing Metrics**: Ringkasan jumlah data masuk, bersih, terimputasi, dan terkarantina per kategori (*Out of Range, Missing/Null, Duplicate, Energy Drop*).
  5. **Floor Climate & Environmental Status**: Tabel kondisi suhu HVAC (`°C`), CO2 (`ppm`), okupansi, dan rasio `kWh/Person` per lantai.
  6. **7-Day Energy Consumption & Efficiency Comparison**: Diagram batang konsumsi kWh 7 hari (menunjukkan lantai paling boros: `FLOOR-10`).
  7. **Hourly Peak Consumption Heatmap Matrix (0–23 Hours)**: Matriks konsumsi per lantai dan jam untuk mengidentifikasi jam puncak pemborosan.
  8. **Energy per Occupant Ratio Trend (`kwh_per_person`)**: Tren efisiensi energi spesifik per orang sepanjang waktu.

---

## 6. Menjalankan Pengujian Otomatis (*Automated Test Suite*)

Seluruh komponen pipeline dilengkapi dengan **63 pengujian otomatis** (unit, integration, dan *end-to-end*) serta *static type checking*:

**Windows (PowerShell) & Mac / Linux (Terminal):**
```bash
docker compose exec simulator pytest src/tests -q
```
**Output yang Akan Keluar:**
```text
64 passed, 1 warning in ~40s
Success: no issues found in 68 source files
```
