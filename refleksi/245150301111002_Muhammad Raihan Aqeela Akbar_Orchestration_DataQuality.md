# Refleksi Individu: Orchestration & Data Quality Lead

- **NIM**: 245150301111002
- **Nama**: Muhammad Raihan Aqeela Akbar (Data Quality & Airflow Orchestrator)
- **Topik**: Topik 1 Varian A — Smart Building Energy
- **Peran Utama**: Orchestration & Data Quality Lead

---

## 1. Kontribusi Spesifik
1. Membangun modul audit kualitas data (`src/warehouse/dq_inspector.py`) berbasis Pandas yang mendeteksi 3 jenis anomali data: pesan duplikat, nilai hilang/null, dan pembacaan di luar rentang fisik (*out-of-range*).
2. Mengembangkan pipeline batch ETL per jam (`src/warehouse/hourly_etl.py`) yang mengekstrak data dari MongoDB, membersihkan dan mengimputasi missing values dengan rata-rata historis terdekat, lalu memuatnya ke Star Schema PostgreSQL.
3. Menyusun Airflow DAGs (`dags/dag_hourly_etl.py` dan `dags/dag_daily_baseline.py`) untuk otomatisasi batch warehouse dan pembaruan berkala profil baseline harian.

## 2. Kendala & Solusi Teknis
- **Kendala**: Terjadinya duplikasi pembacaan meteran saat koneksi simulator mengalami re-transmit yang mengacaukan perhitungan kumulatif energi delta.
- **Solusi**: Menerapkan deduplikasi deterministik berdasarkan `(device_id, timestamp)` keep='first' dan mencatat seluruh jumlah rekaman cacat ke tabel audit `dq_audit_log`.

## 3. Pembelajaran
- Menyadari pentingnya dokumentasi akuntansi data (*audit trail*) dalam menjamin transparansi pipeline ETL data engineering.
