# Ringkasan Slide Presentasi Proyek Akhir PID

**Judul**: Smart Building Energy Monitoring, Streaming Anomaly Detection & OLAP Analytics  
**Mata Kuliah**: Pengolahan dan Integrasi Data (PID)  
**Kelompok**: PID-D-1A (Topik 1 Varian A — Gedung Perkantoran 10 Lantai)  

---

## Slide 1: Judul & Anggota Tim
- Judul Proyek: Smart Building Energy Data Platform
- Anggota Kelompok:
  1. 13521001 — Ingestion & Streaming Lead
  2. 13521002 — Storage & Warehouse Lead
  3. 13521003 — Orchestration & Data Quality Lead
  4. 13521004 — Dashboard & Integration Lead

## Slide 2: Latar Belakang & Masalah Bisnis
- Gedung perkantoran 10 lantai dengan variasi konsumsi energi tinggi pada jam kerja vs malam hari.
- Masalah: Pemborosan energi laten (HVAC menyala di lantai kosong) dan risiko penalti kelebihan beban daya kontrak PLN (450 kW).
- Solusi: Pipeline data terpadu real-time streaming (< 1 menit) + OLAP Data Warehouse 7 hari.

## Slide 3: Arsitektur Pipeline End-to-End
- Diagram blok alur: Simulator IoT -> Mosquitto MQTT -> Bridge -> Kafka -> Spark Streaming -> PostgreSQL & MySQL -> Airflow -> Grafana.

## Slide 4: Skema Pesan IoT & Pengendalian Data Kotor
- Standar envelope JSON: `device_id`, `device_type`, `location_id`, `timestamp`, `data`.
- 3 jenis data cacat yang disimulasikan: Out-of-Range (tegangan 0V/999V), Missing/Null, Duplicate.
- Mekanisme penanganan: Pemisahan karantina Kafka streaming dan imputasi pada batch warehouse ETL.

## Slide 5: Tantangan Signature
- Baseline konsumsi historis 7 hari $\mu, \sigma$ per lantai, per jam, per jenis hari (kerja/libur) disimpan di MySQL.
- Deteksi anomali energi lantai: z-score $|z| > 3.0$.
- Deteksi beban puncak gedung: total daya $> 450.0\text{ kW}$ dalam sliding window 15 menit.

## Slide 6: Star Schema & Desain Warehouse
- Dimensi: `dim_location`, `dim_device`, `dim_time`, `dim_alert_type`.
- Fakta: `fact_reading_hourly`, `fact_alert`, dan tabel audit operasional `dq_audit_log`.

## Slide 7: Tiga Temuan Berbasis Data
1. **Lantai Paling Boros**: Lantai 10 mengonsumsi energi tertinggi (10.750 kWh/minggu).
2. **Jam Puncak Beban**: Pukul 13.00–15.00 hari kerja dengan risiko tinggi pelanggaran kontrak 450 kW.
3. **Efisiensi Okupansi**: Rasio kWh per okupan membengkak di luar jam kerja (phantom load).

## Slide 8: Kesimpulan & Demo Sistem
- Sistem berjalan 100% otomatis dengan satu perintah `docker compose up`.
- Zero-manual configuration untuk database, topik Kafka, dan Grafana dashboard.
