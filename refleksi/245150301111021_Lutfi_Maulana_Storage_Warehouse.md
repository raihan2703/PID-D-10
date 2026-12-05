# Refleksi Individu: Storage & Warehouse Lead

- **NIM**: 245150301111021
- **Nama**: Lutfi Maulana (Storage & Warehouse)
- **Topik**: Topik 1 Varian A — Smart Building Energy
- **Peran Utama**: Storage & Warehouse Lead

---

## 1. Kontribusi Spesifik
1. Mengembangkan raw telemetry sink yang membaca pesan dari Kafka dan menyimpannya secara batch ke koleksi MongoDB `raw_telemetry`, serta menambahkan metadata waktu ingest untuk mendukung penelusuran data.
2. Menyusun skema penyimpanan master data di MySQL untuk batas kontrak daya 450 kW dan profil baseline konsumsi per lantai, jam, serta jenis hari.
3. Menyiapkan skema Data Warehouse PostgreSQL berbentuk Star Schema dan script historical backfill untuk mengisi data historis, dimensi, fakta pembacaan, serta profil baseline yang digunakan oleh proses analitik.

## 2. Kendala & Solusi Teknis
- **Kendala**: Data sistem disimpan pada beberapa layanan dengan kebutuhan yang berbeda: MongoDB untuk arsip telemetri mentah, MySQL untuk master data, dan PostgreSQL untuk analitik warehouse.
- **Solusi**: Memisahkan tanggung jawab tiap penyimpanan dan menyiapkan skema serta proses bootstrap/backfill agar data mentah, referensi baseline, dan data analitik dapat digunakan oleh komponen sistem yang sesuai.

## 3. Pembelajaran
- Memahami bahwa rancangan penyimpanan perlu disesuaikan dengan pola penggunaan data: data mentah perlu dipertahankan untuk audit, sedangkan data warehouse perlu disusun agar mudah dianalisis. Saya juga belajar pentingnya menjaga konsistensi skema dan aliran data saat menghubungkan beberapa jenis database.
