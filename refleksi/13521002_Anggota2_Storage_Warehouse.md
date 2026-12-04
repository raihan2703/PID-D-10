# Refleksi Individu: Storage & Data Warehouse Lead

- **NIM**: 13521002
- **Nama**: Anggota 2 (Database & Data Warehouse Engineer)
- **Topik**: Topik 1 Varian A — Smart Building Energy
- **Peran Utama**: Storage & Warehouse Lead

---

## 1. Kontribusi Spesifik
1. Merancang dan mengimplementasikan sinkronisasi arsip pesan mentah berkecepatan tinggi ke MongoDB (`src/storage/`) dengan pengindeksan compound `(location_id, timestamp)` dan batch flush buffer.
2. Mendesain Star Schema multidimensi di PostgreSQL (`dim_location`, `dim_device`, `dim_time`, `dim_alert_type`, `fact_reading_hourly`, `fact_alert`, `dq_audit_log`) serta skrip inisialisasi SQL otomatis (`config/postgres/init.sql`).
3. Mengembangkan repositori master data dan baseline acuan di MySQL (`power_contract`, `baseline_hourly_consumption`) yang mengintegrasikan query `ON DUPLICATE KEY UPDATE`.

## 2. Kendala & Solusi Teknis
- **Kendala**: Query analitis historis 7 hari membutuhkan waktu respons cepat saat diakses Grafana secara bersamaan dengan operasi upsert hourly ETL.
- **Solusi**: Menambahkan unique constraint terindeks `(time_key, location_key, device_key)` pada tabel fakta dan compound primary key pada tabel dimensi untuk memaksimalkan performa indeks B-Tree.

## 3. Pembelajaran
- Memahami peran perbedaan pola akses antara NoSQL document store (arsip raw fleksibel) dan relational OLAP Star Schema (analisis agregasi terstruktur).
