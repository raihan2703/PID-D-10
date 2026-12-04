# Skenario & Panduan Video Demo Proyek Akhir PID

- **Topik**: Topik 1 Varian A — Smart Building Energy (Gedung Perkantoran 10 Lantai)
- **Durasi Maksimal**: 5 Menit
- **Tautan Video**: [Link Google Drive / YouTube Video Demo](https://drive.google.com/file/d/demo-smart-building-pid/view)

---

## Garis Waktu & Urutan Demonstrasi

| Menit | Segmen Demonstrasi | Komponen yang Ditunjukkan |
|---|---|---|
| 00:00 - 00:45 | **Pengenalan & Arsitektur** | Arsitektur end-to-end, topologi 10 lantai gedung, 30 perangkat IoT (Meteran, HVAC, Okupansi). |
| 00:45 - 01:45 | **Inisialisasi Zero-Manual & Core Stack** | Menjalankan `docker compose up -d`, seluruh 11 container sehat, auto-seeding 7 hari historis ke PostgreSQL & MySQL. |
| 01:45 - 02:45 | **Alur Data Real-Time (< 1 Menit)** | Simulator memancarkan pesan ke MQTT Mosquitto -> Bridge -> Kafka -> Spark Streaming -> PostgreSQL `live_window_metrics`. Tampilan grafik daya total gedung vs Kontrak Daya 450 kW di Grafana. |
| 02:45 - 03:30 | **Tantangan Signature: Alerting Anomali & Beban Puncak** | Anomali energi lantai kosong malam hari ($|z| > 3$) dan beban puncak gedung terdeteksi seketika (< 1 menit) dan muncul pada banner live alerts di Grafana. |
| 03:30 - 04:15 | **Batch ETL & Audit Kualitas Data** | Airflow DAG menjalankan batch ETL Pandas, mendeteksi 10 out-of-range, 10 missing nulls, 5 duplicates, karantina, dan mencatat ke `dq_audit_log`. Panel Data Quality di Grafana. |
| 04:15 - 05:00 | **OLAP Analytics & Temuan Berbasis Data** | Tiga temuan data di dashboard: lantai paling boros (Lantai 10), jam beban puncak (13.00-15.00), dan rasio kWh/orang tertinggi di akhir pekan/malam. Penutup. |
