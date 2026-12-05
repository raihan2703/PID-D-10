# Refleksi Individu: Ingestion & Streaming Lead

- **NIM**: 245150300111040
- **Nama**: Boyjes Sam Domu Situngkir (Data Ingestion & Stream Processing Engineer)
- **Topik**: Topik 1 Varian A — Smart Building Energy
- **Peran Utama**: Ingestion & Streaming Lead

---

## 1. Kontribusi Spesifik
1. Membangun simulator Python (`src/simulator`) yang membangkitkan data telemetri dari 30 perangkat (10 smart meter, 10 HVAC, dan 10 sensor okupansi) dengan laju 1 pesan/detik, serta menyuntikkan 4 jenis data kotor secara terkontrol: *out-of-range*, *missing/null*, *duplicate*, dan *energy drop*.
2. Mengembangkan bridge MQTT → Kafka (`src/bridge`) yang meneruskan pesan telemetri ke topik `building-telemetry` dengan skema JSON seragam (`device_id`, `device_type`, `location_id`, `timestamp`, `data`), dilengkapi log status `forwarded` dan `errors` untuk memantau kesehatan aliran data.
3. Menyusun pemrosesan stream dengan Spark Structured Streaming (`src/spark`, `src/streaming`) yang menghitung *sliding window* 1 menit dan 15 menit (rata-rata daya dan `kwh_per_person`) ke tabel `live_window_metrics`.
4. Mengimplementasikan pendeteksi alert real-time (`src/alerts`) yang menerbitkan `ENERGY_ANOMALY` (`|z| > 3`) dan `PEAK_DEMAND` (`> 450 kW`) ke tabel `live_alerts`.

## 2. Kendala & Solusi Teknis
- **Kendala**: Data kotor yang sengaja disuntikkan, terutama nilai `null` pada `power_kw` dan pesan duplikat, berisiko merusak perhitungan *window* dan memicu alert palsu di Spark Streaming.
- **Solusi**: Menangani nilai `null` dan nilai di luar rentang secara eksplisit pada tahap stream processing sehingga tidak ikut dihitung sebagai anomali, sementara data mentah tetap diteruskan utuh ke Kafka agar dapat diaudit oleh tahap batch. Pemantauan `forwarded` dan `errors` pada bridge dipakai untuk memastikan tidak ada pesan yang hilang di jalur MQTT ke Kafka.

## 3. Pembelajaran
- Memahami bahwa pipeline *streaming* harus tahan terhadap data kotor sejak titik masuk, dan bahwa pemisahan tanggung jawab antara jalur real-time (alert cepat) dan jalur batch (pembersihan menyeluruh) membuat sistem lebih mudah dijaga serta diuji.
