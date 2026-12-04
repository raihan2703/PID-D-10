# Deskripsi Sistem: Smart Building Energy Monitoring & Anomaly Detection

**Mata Kuliah**: Pengolahan dan Integrasi Data (PID)  
**Topik**: Topik 1 Varian A — Smart Building Energy (Gedung Perkantoran 10 Lantai)  
**Kelompok**: PID-D-1A  

---

## 1. Deskripsi Sistem & Latar Belakang

### Apa itu Sistem ini?
Sistem ini adalah **platform data analitik dan pemantauan energi siber-fisik (*cyber-physical data platform*)** berbasis IoT untuk gedung perkantoran bertingkat **10 lantai**. Sistem ini mengintegrasikan pemrosesan data *streaming real-time* berlatensi rendah (< 1 menit) dengan *batch analytics* pergudangan data multidimensi (Star Schema 7 hari) dan pemantauan visual terpadu di Grafana.

### Masalah Nyata yang Diselesaikan:
1. **Pemborosan Beban Siluman (*Phantom Loads*)**: 
   Sistem pendingin ruangan (HVAC) dan peralatan kantor yang sering kali tetap menyala penuh pada malam hari atau akhir pekan di area kosong tanpa penghuni.
2. **Risiko Penalti Beban Puncak (*Peak Demand Penalty*)**: 
   Perusahaan penyedia listrik memberlakukan tarif denda yang mahal jika akumulasi daya listrik gedung melampaui batas Kontrak Daya sebesar **450 kW**.
3. **Kerusakan & Kebisingan Data IoT (*Data Quality Issues*)**: 
   Sensor fisik di lapangan rentan menghasilkan anomali (lonjakan tegangan fisik mustahil 999V atau 0V), data *null/missing* saat gangguan jaringan, serta pesan duplikat akibat transmisi ulang MQTT.

---

## 2. Arsitektur Komponen & Alur Data (*End-to-End*)

Sistem dibangun dengan arsitektur **Lambda / Kappa hybrid** yang menggabungkan jalur *Speed Layer* (streaming real-time) dan *Batch Layer* (analitik pergudangan data):

```text
[1. Simulator IoT] (30 Perangkat di 10 Lantai)
         │  (Protokol MQTT via port 1883)
         ▼
[2. Mosquitto Broker] ──► [Bridge Worker] ──► [Apache Kafka] (Topik: building-telemetry)
                                                     │
         ┌───────────────────────────────────────────┴───────────────────────────────────────────┐
         │                                                                                       │
         ▼ (Konsumsi Mikro-batch 5s)                                                             ▼ (Arsip Mentah Otomatis)
[3. PySpark Structured Streaming]                                                        [MongoDB Database]
         │                                                                                       │ (Koleksi: raw_telemetry)
         ├─────────────────────────────────────────┐                                             │
         │ (Jika data cacat fisik)                 │ (Jika data valid)                           │ (Ekstraksi Batch per Jam)
         ▼                                         ▼                                             ▼
[Kafka: telemetry-quarantine]         [Sliding Window 1m & 15m]                          [Batch ETL Engine (Pandas)]
                                                   │                                             │
                                                   ├──────────────────────────┐                  ├─ Imputasi Data Null
                                                   │                          │                  ├─ Deduplikasi
                                                   ▼                          ▼                  └─ Audit ke dq_audit_log
                                        [PostgreSQL Live Store]       [Deteksi Anomali]                  │
                                        • live_window_metrics         • |z| > 3 vs Baseline              ▼
                                        • live_alerts                 • Total Beban > 450 kW   [PostgreSQL Star Schema DWH]
                                                   │                          │                • fact_reading_hourly
                                                   └─────────────┬────────────┘                • fact_alert
                                                                 │                             • Dimensi: location, device, time
                                                                 ▼                                       │
                                                    [Unified Grafana Dashboard] ◄────────────────────────┘
                                                    • Row 1: Real-Time (< 1m)
                                                    • Row 2: 7-Day OLAP Analytics
                                                    • Row 3: Data Quality Audit
```

### Rincian Perjalanan Data Langkah-demi-Langkah:

1. **Pembangkitan Data (IoT Simulator)**:
   * Menyimulasikan 10 lantai gedung perkantoran. Setiap lantai memiliki 3 jenis perangkat (total **30 perangkat**):
     * **Smart Meter (`MTR-F01` s/d `F10`)**: Mengukur daya aktif (`power_kw`), akumulasi energi (`energy_kwh`), dan tegangan listrik (`voltage_v`).
     * **HVAC Unit (`HVAC-F01` s/d `F10`)**: Mengukur suhu pasokan udara (`supply_temp_c`), suhu target (`setpoint_c`), dan status (`ON`/`OFF`).
     * **Sensor Okupansi (`OCC-F01` s/d `F10`)**: Menghitung jumlah manusia di ruangan (`people_count`) dan konsentrasi udara (`co2_ppm`).
   * Setiap detik memancarkan pesan JSON ke broker Mosquitto MQTT dengan topik berstruktur `building/floor_XX/type/device_id`.
   * Dilengkapi generator pola realistis jam kerja kantor (*diurnal pattern*): beban naik tajam pada jam sibuk siang hari dan turun ke *base load* pada malam/akhir pekan.
   * Disuntikkan anomali data kotor terkontrol: $5\%$ *out-of-range*, $5\%$ *missing/null*, dan $3\%$ duplikat.

2. **Ingestion Backbone (MQTT ➔ Kafka)**:
   * **Mosquitto MQTT** bertindak sebagai perantara ringan IoT di sisi lapangan/edge.
   * **Bridge Worker (`src.bridge.main`)** mengonsumsi pesan dari MQTT dan meneruskannya ke broker **Apache Kafka** pada topik utama `building-telemetry` (3 partisi) dengan partition key `device_id`.

3. **Penyimpanan Data Mentah (*Data Lake Store*)**:
   * **Raw Sink Worker (`src.storage.main`)** mengonsumsi Kafka secara paralel dan menyimpan seluruh pesan mentah JSON ke dalam **MongoDB** (`smart_building.raw_telemetry`) sebagai arsip jejak audit (*immutable raw data store*).

4. **Pemrosesan Streaming Real-Time (PySpark)**:
   * Mengonsumsi aliran Kafka secara mikro-batch interval 5 detik.
   * Melakukan validasi fisik seketika: Jika tegangan $0$V / $999$V, suhu di luar batas, atau daya negatif, data langsung disortir dan dibuang ke topik karantina Kafka: `telemetry-quarantine`.
   * Data bersih diagregasikan menggunakan *sliding window*:
     * **Window 1 Menit (Slide 30 detik)**: Menghitung daya rata-rata, suhu, CO2, dan okupansi per lantai ➔ Disimpan ke tabel PostgreSQL `live_window_metrics`.
     * **Window 15 Menit (Slide 1 menit)**: Menghitung total daya seluruh gedung dan dievaluasi terhadap ambang batas kontrak daya 450 kW serta baseline statistik lantai.

5. **Pemrosesan Batch & Pergudangan Data (Warehouse ETL)**:
   * Menangani data historis 7 hari yang dirangkum per jam (*hourly granularity*).
   * Melakukan pembersihan (*cleansing*): imputasi nilai *null* menggunakan moving average historis per lantai, dan deduplikasi pesan.
   * Hasilnya dimuat ke tabel fakta Star Schema: `fact_reading_hourly`, `fact_alert`, dan `dq_audit_log`.

---

## 3. Pemrosesan Data Khusus & Detail Algoritma

### A. Validasi Kualitas Data (*Data Quality & Quarantine*)
Sistem menerapkan aturan batas kewajaran fisik (*physical boundary rules*):
* **Tegangan Listrik**: Wajib $0 < \text{voltage} < 900\text{ V}$ (standar $220\text{ V} \pm 10\%$).
* **Daya Aktif**: Wajib $0 \le \text{power} \le 500\text{ kW}$.
* **Suhu Pasokan HVAC**: Rentang wajar $-10^\circ\text{C}$ hingga $90^\circ\text{C}$.
* **Okupansi Lantai**: Wajib $0 \le \text{people} \le 500\text{ orang}$.
* **Kadar CO2**: Rentang wajar $200 \le \text{CO2} \le 5000\text{ ppm}$.

> **Penanganan:** Pada streaming, data cacat fisik langsung diisolasi ke topik Kafka `telemetry-quarantine`. Pada batch ETL, data *missing* diisi dengan rata-rata jam terdekat dan dicatat di `dq_audit_log`.

---

### B. Tantangan Signature: 2 Algoritma Deteksi Anomali

1. **Deteksi Anomali Konsumsi Lantai ($|z| > 3.0$)**:
   * Di MySQL tersimpan tabel `baseline_hourly_consumption` yang mencatat profil statistik: rata-rata ($\mu$) dan deviasi standar ($\sigma$) konsumsi daya tiap lantai untuk 24 jam dan tipe hari (*weekday* vs *weekend*).
   * Spark menghitung nilai standar skor (*z-score*):
     $$z = \frac{P_{\text{terukur}} - \mu}{\sigma}$$
   * Jika $|z| > 3.0$ (terutama di lantai kosong pada malam hari di mana seharusnya lampu & AC mati), sistem langsung menerbitkan alert `ENERGY_ANOMALY` tingkat `WARNING` atau `CRITICAL` dalam waktu **< 1 menit**.

2. **Deteksi Pelanggaran Batas Kontrak Daya Gedung ($> 450.0\text{ kW}$)**:
   * Pada window 15 menit, Spark menjumlahkan konsumsi daya seluruh 10 lantai:
     $$P_{\text{gedung}} = \sum_{i=1}^{10} P_{\text{lantai } i}$$
   * Jika $P_{\text{gedung}} > 450.0\text{ kW}$ (ambang batas kontrak di MySQL), sistem seketika memicu notifikasi `PEAK_DEMAND` dengan tingkat `CRITICAL` ke tabel `live_alerts`.

---

### C. Desain Star Schema di PostgreSQL

Untuk kueri analitik 7 hari yang sangat cepat dan terstruktur, database PostgreSQL `smart_building_dwh` dimodelkan dengan **Star Schema**:
* **Tabel Dimensi**:
  * `dim_location`: Profil lantai (nomor lantai, luas area $\text{m}^2$, tipe zona kerja).
  * `dim_device`: Metadata perangkat (tipe, nomor seri, lokasi lantai).
  * `dim_time`: Hirarki waktu (jam, hari, bulan, tahun, flag weekend/holiday).
  * `dim_alert_type`: Klasifikasi alert (`ENERGY_ANOMALY`, `PEAK_DEMAND`, tingkat keparahan).
* **Tabel Fakta**:
  * `fact_reading_hourly`: 1.680 record fakta per jam (daya rata-rata, daya puncak, delta kWh, okupansi, suhu, rasio kWh/orang).
  * `fact_alert`: Riwayat anomali historis beserta nilai terukur dan z-score.
  * `dq_audit_log`: Rekam jejak pembersihan data kotor (out-of-range, missing, duplicate).

---

## 4. Tiga Temuan Bisnis Berbasis Data (*Insights*) yang Dihasilkan

Dari analisis kueri SQL terhadap 7 hari data historis warehouse:

1. **Lantai Paling Boros**:
   * **Lantai 10 (`FLOOR-10`)** mengonsumsi energi paling tinggi (**10.824,5 kWh** dalam 7 hari), 2,1 kali lipat lebih boros dari Lantai 1. Penyebabnya adalah beban server lokal lantai atas serta panas radiasi atap gedung yang memaksa pendingin HVAC bekerja ekstra keras.
2. **Jam Rawan Pelanggaran Kontrak Daya**:
   * Lonjakan beban yang mendekati/melampaui 450 kW terkonsentrasi pada **pukul 13.00 – 15.00** hari kerja. Ini akibat kombinasi okupansi tertinggi pasca makan siang dan suhu terpanas siang hari. Pengelola gedung disarankan menerapkan strategi *pre-cooling* pada pukul 11.00 untuk meratakan kurva beban (*peak shaving*).
3. **Pemborosan Beban Siluman (*Phantom Load*)**:
   * Rasio konsumsi per orang pada akhir pekan dan malam hari melonjak drastis hingga **8,45 kWh/orang**, dibandingkan hanya **1,12 kWh/orang** di jam kerja normal. Hal ini membuktikan AC dan penerangan lantai tetap beroperasi penuh meskipun hanya dihuni 1–2 pekerja lembur di ruangan.

---

## 5. Panduan Lengkap Dashboard Grafana & Identifikasi Panel

Dashboard terpadu Grafana (`smart-building-unified`) dirancang untuk memadukan tiga lapisan kebutuhan operasional dan analitikal gedung perkantoran: **Operasional Real-Time**, **Analitik OLAP 7 Hari**, dan **Audit Kualitas Data**.

---

### A. Mengapa Grafik Daya Awalnya Besar (~430 kW) Lalu Turun Menjadi ~120 kW?

Fenomena transisi grafik daya pada panel utama terjadi karena pemodelan konsumsi listrik riil gedung perkantoran (*Diurnal Cycle Pattern*) yang disimulasikan oleh generator IoT (`src/simulator/generator.py`) dan proses inisialisasi awal (*bootstrap seeding*):

1. **Bagian Awal Grafik (Sisi Kiri, ~420 – 435 kW)**:
   - Saat kontainer pertama kali dinyalakan, modul `init-setup` melakukan seeding 15 jendela waktu 1 menit terakhir (*bootstrap backfill*) yang merepresentasikan kondisi jam kerja sibuk (*peak hours / workday daytime*).
   - Pada jam kantor normal (08:00 – 17:00), faktor aktivitas manusia (`activity factor`) bernilai tinggi ($0.75 - 0.95$). Seluruh sistem pendingin ruangan (HVAC) menyala penuh (*Heavy Load*), okupansi gedung padat (50–150 orang per lantai), dan daya listrik smart meter per lantai berada di kisaran $40 - 45\text{ kW}$.
   - Total daya aktif 10 lantai gedung saat jam puncak:
     $$10 \text{ lantai} \times \approx 43\text{ kW} \approx \mathbf{430\text{ kW}}$$ (mendekati batas kontrak PLN 450 kW).

2. **Mengapa Turun Menjadi ~120 kW (Sisi Kanan)**:
   - Ketika simulator real-time berjalan dan membaca jam sistem lokal (atau saat waktu berada di luar jam operasional kantor: malam hari, dini hari, atau pagi sebelum jam 08.00), gedung masuk ke status **Off-Peak / Base Load**.
   - Pada kondisi luar jam kerja:
     - Okupansi gedung turun drastis (hampir 0 orang).
     - Sistem pendingin (HVAC) otomatis masuk ke mode *Idle / Standby*.
     - Setiap lantai hanya menggunakan daya *baseload* esensial (lampu darurat, server lokal, peralatan standby) sebesar $\approx 10 - 14\text{ kW}$ per lantai.
   - Total daya 10 lantai saat luar jam kerja:
     $$10 \text{ lantai} \times \approx 12\text{ kW} \approx \mathbf{120 - 125\text{ kW}}$$
3. **Kesimpulan Tampilan**:
   Grafik *Time Series* menyajikan kontinuitas dari data bootstrap jam sibuk menuju data streaming real-time jam non-operasional, sehingga terlihat transisi penurunan beban yang realistis.

---

### B. Rincian & Keterkaitan 13 Panel Dashboard Grafana

Dashboard terbagi ke dalam 3 baris (*Rows*) utama:

#### Row 1: ⚡ Real-Time Operational Monitoring (< 1 Min Latency)
*Sumber Data: Tabel `live_window_metrics` & `live_alerts` di PostgreSQL DWH.*  
*Penyedia Data: Simulator IoT ➔ Mosquitto MQTT ➔ Bridge ➔ Kafka (`building-telemetry`) ➔ **PySpark Structured Streaming**.*

| No | Nama Panel | Tipe Visualisasi | Apa yang Ditampilkan? | Kueri SQL Utama | Keterkaitan Arsitektur & Bisnis |
|:--:|---|:--:|---|---|---|
| **1** | **Total Building Active Power vs Contract Limit (450 kW)** | *Time Series* | Perbandingan grafik garis total konsumsi daya 10 lantai gedung secara streaming vs ambang batas Kontrak PLN (**450 kW**). | `SELECT window_end AS "time", SUM(avg_power_kw) AS "Total Building Power (kW)", 450.0 AS "Contract Limit (450 kW)" FROM live_window_metrics WHERE window_duration IN ('1m', '1 minute') GROUP BY window_end ORDER BY window_end ASC;` | Indikator utama pengelola gedung untuk memantau beban puncak agar terhindar dari penalti kelebihan beban listrik PLN (*peak demand penalty*). |
| **2** | **Current Building Load** | *Gauge* | Nilai beban gedung saat ini dengan presisi **2 angka desimal** (contoh: `121.45 kW`) serta penanda warna (*Hijau* <360 kW, *Kuning* 360–450 kW, *Merah* >450 kW). | `SELECT ROUND(CAST(COALESCE(SUM(avg_power_kw), 0.0) AS numeric), 2) AS "Current Load (kW)" FROM live_window_metrics WHERE window_duration IN ('1m', '1 minute') AND window_end = (SELECT MAX(window_end) FROM live_window_metrics WHERE window_duration IN ('1m', '1 minute'));` | Mengambil data window terakhir (`MAX(window_end)`). Memberikan informasi instan kepada operator mengenai status beban saat ini. |
| **3** | **Live Alerts Count** | *Stat KPI* | Total jumlah notifikasi anomali yang sedang aktif secara real-time. | `SELECT COUNT(*) AS "Active Alerts" FROM live_alerts;` | Memantau lonjakan insiden anomali secara agregat dari tabel `live_alerts`. |
| **4** | **🚨 Real-Time Live Alerts Banner** | *Table* | Banner peringatan anomali seketika: waktu deteksi, kode alert (`ENERGY_ANOMALY` / `PEAK_DEMAND`), tingkat keparahan, lokasi lantai, nilai terukur, threshold, nilai $z$-score, dan pesan insiden. | `SELECT alert_time AS "Time", alert_code AS "Alert Code", severity AS "Severity", location_id AS "Location", ROUND(CAST(measured_value AS numeric), 2) AS "Measured (kW)", ROUND(CAST(threshold_value AS numeric), 2) AS "Threshold (kW)", ROUND(CAST(z_score AS numeric), 2) AS "z-Score", message AS "Message" FROM live_alerts ORDER BY alert_time DESC LIMIT 25;` | Dihasilkan oleh modul `AnomalyDetector` di PySpark Streaming yang mengevaluasi sliding window 15 menit terhadap baseline profil MySQL (`|z| > 3.0`) atau kelebihan beban kontrak 450 kW. |
| **5** | **HVAC Operational Status & Climate per Floor** | *Table* | Matriks operasional iklim mikro tiap lantai (Lantai 1–10): Daya Listrik (kW), Suhu Udara (°C), Konsentrasi CO2 (ppm), Jumlah Okupan, dan Status Operasi HVAC (`HEAVY LOAD`, `NORMAL`, `IDLE / OFF`). | `SELECT location_id AS "Floor", ROUND(CAST(avg_power_kw AS numeric), 2) AS "Power (kW)", ROUND(CAST(avg_temp_c AS numeric), 1) AS "Temp (°C)", ROUND(CAST(avg_co2_ppm AS numeric), 0) AS "CO2 (ppm)", ROUND(CAST(avg_occupancy AS numeric), 0) AS "Occupancy", CASE WHEN avg_power_kw >= 25.0 THEN 'HEAVY LOAD' WHEN avg_power_kw >= 10.0 THEN 'NORMAL' ELSE 'IDLE / OFF' END AS "HVAC State" FROM live_window_metrics WHERE window_duration IN ('1m', '1 minute') AND window_end = (SELECT MAX(window_end) FROM live_window_metrics WHERE window_duration IN ('1m', '1 minute')) ORDER BY location_id ASC;` | Mengintegrasikan 3 sensor terpisah per lantai (*Smart Meter, HVAC, Sensor Okupansi*) untuk memverifikasi kenyamanan ruangan dan efisiensi AC. |

---

#### Row 2: 📊 7-Day Multi-Dimensional OLAP Analytics
*Sumber Data: PostgreSQL Star Schema (`fact_reading_hourly`, `dim_location`, `dim_time`, `fact_alert`, `dim_alert_type`).*  
*Penyedia Data: MongoDB (`raw_telemetry`) ➔ **Apache Airflow Hourly ETL DAG** ➔ PostgreSQL Star Schema.*

| No | Nama Panel | Tipe Visualisasi | Apa yang Ditampilkan? | Kueri SQL Utama | Keterkaitan Arsitektur & Bisnis |
|:--:|---|:--:|---|---|---|
| **6** | **7-Day Energy Consumption & Efficiency Comparison** | *Bar Chart* | Peringkat konsumsi energi kumulatif (kWh) dan rata-rata daya per lantai selama 7 hari. | `SELECT dl.location_id AS "Floor", ROUND(CAST(SUM(frh.energy_kwh_delta) AS numeric), 2) AS "Total kWh", ROUND(CAST(AVG(frh.avg_power_kw) AS numeric), 2) AS "Avg Power (kW)" FROM fact_reading_hourly frh JOIN dim_location dl ON frh.location_key = dl.location_key GROUP BY dl.location_id ORDER BY "Total kWh" DESC;` | Analisis manajerial mingguan untuk menemukan lantai yang paling boros energi (misal: Lantai 10 dengan beban server dan atap panas). |
| **7** | **Hourly Peak Consumption Heatmap Matrix (0–23 Hours)** | *Table Matrix* | Matriks pola konsumsi listrik per jam (jam 0 s.d. 23) untuk seluruh 10 lantai gedung. | `SELECT dt.hour AS "Hour of Day", dl.location_id AS "Floor", ROUND(CAST(AVG(frh.avg_power_kw) AS numeric), 2) AS "Avg Power (kW)" FROM fact_reading_hourly frh JOIN dim_time dt ON frh.time_key = dt.time_key JOIN dim_location dl ON frh.location_key = dl.location_key GROUP BY dt.hour, dl.location_id ORDER BY dt.hour ASC, dl.location_id ASC;` | Menghubungkan dimensi waktu dan lokasi untuk mengidentifikasi jam mulai nyala AC pagi hari dan jam pemborosan malam hari. |
| **8** | **Energy per Occupant Ratio Trend (kWh per Person)** | *Time Series* | Tren efisiensi energi spesifik (kWh listrik yang dikonsumsi per orang di dalam gedung) sepanjang waktu. | `SELECT dt.timestamp AS "time", ROUND(CAST(AVG(frh.kwh_per_person) AS numeric), 4) AS "kWh per Person", ROUND(CAST(AVG(frh.avg_occupancy) AS numeric), 1) AS "Occupancy" FROM fact_reading_hourly frh JOIN dim_time dt ON frh.time_key = dt.time_key WHERE frh.kwh_per_person IS NOT NULL GROUP BY dt.timestamp ORDER BY dt.timestamp ASC;` | Dihitung pada batch ETL ($\frac{\Delta\text{kWh}}{\text{okupansi}}$). Membuktikan adanya *phantom load* jika rasio melonjak drastis saat malam/akhir pekan saat orang sedikit. |
| **9** | **Historical Alert Incidents Distribution by Hour** | *Bar Chart* | Frekuensi kemunculan anomali berdasarkan jam dalam sehari (0–23). | `SELECT dt.hour AS "Hour", dat.alert_code AS "Alert Type", COUNT(*) AS "Incidents" FROM fact_alert fa JOIN dim_time dt ON fa.time_key = dt.time_key JOIN dim_alert_type dat ON fa.alert_type_key = dat.alert_type_key GROUP BY dt.hour, dat.alert_code ORDER BY dt.hour ASC;` | Menganalisis korelasi waktu terhadap insiden anomali konsumsi energi dan kelebihan beban. |

---

#### Row 3: 🛡️ Data Quality Audit & Pipeline Reliability
*Sumber Data: Tabel `dq_audit_log` di PostgreSQL DWH.*  
*Penyedia Data: **Data Quality Inspector** pada ETL Batch & PySpark Quarantine Stream.*

| No | Nama Panel | Tipe Visualisasi | Apa yang Ditampilkan? | Kueri SQL Utama | Keterkaitan Arsitektur & Bisnis |
|:--:|---|:--:|---|---|---|
| **10** | **Data Quality Pipeline Totals** | *Stat KPI* | Rekapitulasi volume: Total Data Masuk, Data Bersih (*Clean*), Data Cacat Terdeteksi (*Dirty*), dan Data yang Berhasil Ditangani/Dikarantina. | `SELECT COALESCE(SUM(total_records_ingested), 0) AS "Total Ingested", COALESCE(SUM(clean_records_count), 0) AS "Clean Data", COALESCE(SUM(out_of_range_count + missing_null_count + duplicate_count), 0) AS "Dirty Data Detected", COALESCE(SUM(imputed_records_count + quarantined_records_count), 0) AS "Handled / Quarantined" FROM dq_audit_log;` | Bukti kuantitatif audit bahwa sistem mendeteksi suntikan data kotor dari simulator ($5\%$ out-of-range, $5\%$ missing, $3\%$ duplikat). |
| **11** | **Pipeline Data Quality Success Rate** | *Gauge* | Persentase data yang berhasil diproses bersih atau diperbaiki (normalnya di kisaran **87% – 92%**). | `SELECT ROUND(CAST(CASE WHEN COALESCE(SUM(total_records_ingested), 0) = 0 THEN 100.0 ELSE (CAST(SUM(clean_records_count + imputed_records_count) AS float) / NULLIF(SUM(total_records_ingested), 0)) * 100.0 END AS numeric), 2) AS "Clean Process Rate (%)" FROM dq_audit_log;` | Mengukur reliabilitas data pipeline secara matematis: $\frac{\text{clean} + \text{imputed}}{\text{total masuk}} \times 100\%$. |
| **12** | **Dirty Data Breakdown by Category** | *Bar Chart* | Distribusi data cacat berdasarkan 3 kategori: *Out of Range* (nilai ekstrem fisik), *Missing / Null* (data rumpang), dan *Duplicate Records* (pesan ganda). | `SELECT 'Out of Range' AS "Category", COALESCE(SUM(out_of_range_count), 0) AS "Count" FROM dq_audit_log UNION ALL SELECT 'Missing / Null' AS "Category", COALESCE(SUM(missing_null_count), 0) AS "Count" FROM dq_audit_log UNION ALL SELECT 'Duplicate' AS "Category", COALESCE(SUM(duplicate_count), 0) AS "Count" FROM dq_audit_log;` | Memverifikasi ketepatan filter aturan validasi fisik dan deduplikasi pipeline. |
| **13** | **Detailed Data Quality Audit Log Records** | *Table* | Jejak audit transparan (*audit trail*) setiap eksekusi batch: waktu batch, jumlah data masuk, jumlah cacat per kategori, dan catatan penanganan. | `SELECT batch_time AS "Batch Time", total_records_ingested AS "Ingested", out_of_range_count AS "Out of Range", missing_null_count AS "Missing / Null", duplicate_count AS "Duplicate", clean_records_count AS "Clean", imputed_records_count AS "Imputed", quarantined_records_count AS "Quarantined", details AS "Notes" FROM dq_audit_log ORDER BY batch_time DESC LIMIT 20;` | Rekam jejak kepatuhan data (*data governance*) yang dicatat secara otomatis oleh Airflow DAG `dag_hourly_etl`. |

---

## 6. Ringkasan Singkat untuk Presentasi / Tanya Jawab

Jika dosen atau penguji menanyakan intisari sistem saat demonstrasi atau sidang:
> *"Sistem kami adalah platform data IoT end-to-end untuk efisiensi energi gedung 10 lantai. Kami menerima 30 telemetri sensor via MQTT ke Kafka, memprosesnya secara real-time menggunakan PySpark Streaming untuk mendeteksi anomali z-score dan beban puncak 450 kW di bawah 1 menit, mengarsipkan data mentah di MongoDB, serta merangkumnya ke Data Warehouse PostgreSQL Star Schema untuk analitik tren 7 hari dan audit kualitas data di Grafana secara 100% otomatis."*
