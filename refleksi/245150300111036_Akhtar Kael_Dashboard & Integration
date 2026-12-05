# Refleksi Individu: Dashboard & Integration Lead

- **NIM**: 245150300111036
- **Nama**: Akhtar Kael (Dashboard & Integration)
- **Topik**: Topik 1 Varian A — Smart Building Energy
- **Peran Utama**: Dashboard & Integration Lead

---

## 1. Kontribusi Spesifik
1. Menyiapkan dan memverifikasi dashboard Grafana (`http://localhost:3000`) yang menampilkan tiga baris panel: **Real-Time Monitoring** (total daya gedung vs kontrak 450 kW, gauge beban, banner live alert `ENERGY_ANOMALY`/`PEAK_DEMAND`, status HVAC per lantai), **7-Day OLAP Analytics** (perbandingan konsumsi antar lantai, heatmap konsumsi per jam, tren `kWh/Person`, distribusi alert per jam dalam WIB), dan **Data Quality** (total data masuk, clean rate, rincian data kotor, audit log).
2. Memverifikasi integrasi end-to-end seluruh layanan melalui satu `docker-compose.yml`, mencakup simulator, Mosquitto (MQTT), bridge, Kafka, Spark Structured Streaming, MongoDB, MySQL, PostgreSQL, Airflow, dan Grafana, menggunakan `docker compose ps` dan health check Grafana (`/api/health`).
3. Menyusun dan merekam bagian demo video (maks. 1 menit) yang memperlihatkan seluruh layanan berjalan terintegrasi serta alur data dari simulator hingga tampil di dashboard secara otomatis tanpa langkah manual.

## 2. Kendala & Solusi Teknis
- **Kendala**: Saat `docker compose up -d --build` pertama kali dijalankan, kontainer MySQL belum berstatus *healthy* tepat waktu sehingga empat layanan yang bergantung padanya (`grafana`, `airflow`, `spark-streaming`, `init-setup`) tidak ikut menyala dan muncul pesan *dependency failed to start*.
- **Solusi**: Menunggu MySQL selesai inisialisasi hingga berstatus `healthy`, lalu menjalankan ulang `docker compose up -d` (tanpa `--build`) agar layanan yang tertunda ikut menyala. Kondisi akhir diverifikasi dengan `docker compose ps -a`.
- **Kendala**: Instalasi Docker Desktop memerlukan komponen WSL 2, dan distribusi Ubuntu tidak terpasang dengan sempurna.
- **Solusi**: Memastikan komponen WSL 2 aktif dengan `wsl --update`, karena Docker Desktop hanya membutuhkan WSL 2 dan bukan distribusi Ubuntu secara khusus.

## 3. Pembelajaran
- Memahami bahwa pada sistem multi-layanan, urutan start dan *healthcheck* (`depends_on` dengan kondisi `service_healthy`) sangat menentukan keberhasilan integrasi, dan kegagalan satu layanan dasar dapat menahan layanan lain.
- Menyadari bahwa dashboard monitoring hanya bermakna jika seluruh pipeline di hulu (ingestion, streaming, warehouse, data quality) sudah berjalan dan terisi data, sehingga verifikasi integrasi harus dilakukan sebelum demo.
