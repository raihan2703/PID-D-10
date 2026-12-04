# Refleksi Individu: Ingestion & Streaming Lead

- **NIM**: 13521001
- **Nama**: Anggota 1 (Ingestion & Streaming Specialist)
- **Topik**: Topik 1 Varian A — Smart Building Energy (Gedung Perkantoran 10 Lantai)
- **Peran Utama**: Ingestion & Stream Processing Lead

---

## 1. Kontribusi Spesifik
1. Membangun simulator IoT Python multithreaded (`src/simulator/`) yang memodelkan 10 lantai gedung perkantoran (30 perangkat aktif: Smart Meter, HVAC, Sensor Okupansi) dengan pola diurnal konsumsi realistis dan penyisipan controlled dirty data.
2. Mengembangkan lightweight MQTT-to-Kafka Bridge (`src/bridge/`) untuk mentransformasi topik semantik hierarkis `building/floor_XX/type/device_id` menjadi Kafka topic `building-telemetry`.
3. Mengonfigurasi PySpark Structured Streaming (`src/streaming/`) dengan sliding window 1 menit dan 15 menit, serta memisahkan rekaman cacat fisik ke Kafka quarantine topic `telemetry-quarantine`.

## 2. Kendala & Solusi Teknis
- **Kendala**: Terjadinya data skew saat simulator memancarkan 30 pesan per detik secara serentak, yang sempat menyebabkan latensi agregasi mikro-batch Spark membengkak di atas 5 detik.
- **Solusi**: Mengoptimalkan partisi Kafka topic menjadi 3 partisi dan menyetel `maxOffsetsPerTrigger=1000` dengan interval pemicu streaming 5 detik serta idempotent sink upsert ke PostgreSQL.

## 3. Pembelajaran
- Memahami trade-off latensi vs throughput pada sliding window streaming.
- Mempelajari penanganan watermarking dan late arrival data pada event time processing.
