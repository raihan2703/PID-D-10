# Refleksi Individu: Dashboard & Integration Lead

- **NIM**: 13521004
- **Nama**: Anggota 4 (Visualization & DevOps Integration Engineer)
- **Topik**: Topik 1 Varian A — Smart Building Energy
- **Peran Utama**: Dashboard & System Integration Lead

---

## 1. Kontribusi Spesifik
1. Merancang dan mengonfigurasi otomatisasi provisioning Grafana (`config/grafana/provisioning/`) tanpa konfigurasi manual UI saat container pertama kali dijalankan.
2. Membangun Unified Monitoring Dashboard (`smart_building_dashboard.json`) dengan 3 row lengkap: Real-Time Operational Monitoring (< 1 menit), 7-Day Multi-Dimensional OLAP Analytics, dan Data Quality Pipeline Audit.
3. Menyusun arsitektur Docker Compose terpadu dengan healthcheck dependencies, volume persistence, dan script end-to-end zero-manual initialization (`seed_historical_data.py`).

## 2. Kendala & Solusi Teknis
- **Kendala**: Dashboard Grafana sempat gagal memuat datasource jika container PostgreSQL membutuhkan waktu lebih lama untuk menyelesaikan inisialisasi awal skema.
- **Solusi**: Menambahkan konfigurasi `healthcheck` berbasis `pg_isready` dan `mysqladmin ping` serta dependensi `condition: service_healthy` pada layanan turunan.

## 3. Pembelajaran
- Mempelajari integrasi sistem siber-fisik end-to-end dari level hardware simulated messages sampai ke executive monitoring panels.
