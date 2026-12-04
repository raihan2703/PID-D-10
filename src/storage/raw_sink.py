import json
import logging
import time
from typing import Any, Dict, List, Optional
from src.storage.mongo import MongoTelemetryStore

logger = logging.getLogger(__name__)

class RawTelemetrySink:
    """
    Dedicated worker that streams raw IoT telemetry from Kafka to MongoDB collection raw_telemetry.
    Per ADR-0003, isolates raw storage from Spark Structured Streaming to avoid I/O bottlenecks.
    """
    def __init__(
        self,
        kafka_consumer: Optional[Any] = None,
        mongo_store: Optional[MongoTelemetryStore] = None,
        kafka_bootstrap: str = "localhost:9092",
        kafka_topic: str = "building-telemetry",
        consumer_group: str = "raw-telemetry-archiver",
        batch_size: int = 50,
        flush_interval_sec: float = 2.0
    ):
        self.kafka_consumer = kafka_consumer
        self.mongo_store = mongo_store or MongoTelemetryStore()
        self.kafka_bootstrap = kafka_bootstrap
        self.kafka_topic = kafka_topic
        self.consumer_group = consumer_group
        self.batch_size = batch_size
        self.flush_interval_sec = flush_interval_sec

        self._buffer: List[Dict[str, Any]] = []
        self._last_flush = time.time()
        self._stop_requested = False

        self.total_messages_received = 0
        self.total_records_inserted = 0
        self.batches_inserted = 0
        self.errors_count = 0

    def process_record(self, raw_bytes: bytes) -> bool:
        """
        Parses incoming Kafka message payload and adds to buffer.
        Triggers flush if buffer reaches batch_size.
        """
        self.total_messages_received += 1
        try:
            if isinstance(raw_bytes, bytes):
                payload_str = raw_bytes.decode("utf-8")
            else:
                payload_str = str(raw_bytes)

            # Gracefully ignore initial probe / handshake messages
            if payload_str.strip() in ("__init__", "init", ""):
                return True

            data = json.loads(payload_str)
            if not isinstance(data, dict):
                raise ValueError("Payload must be a JSON object")

            if data.get("device_id") in ("__init__", "__probe__"):
                return True

            self._buffer.append(data)
            if len(self._buffer) >= self.batch_size:
                self.flush_buffer()
            return True
        except Exception as e:
            self.errors_count += 1
            logger.error("Failed to parse Kafka raw payload: %s", e)
            return False

    def flush_buffer(self) -> int:
        """
        Flushes buffered telemetry records into MongoDB.
        """
        if not self._buffer:
            self._last_flush = time.time()
            return 0

        to_insert = self._buffer
        self._buffer = []
        self._last_flush = time.time()

        try:
            inserted = self.mongo_store.insert_batch(to_insert)
            self.total_records_inserted += inserted
            self.batches_inserted += 1
            logger.info("Flushed batch of %d raw telemetry records to MongoDB (total: %d)", inserted, self.total_records_inserted)
            return inserted
        except Exception as e:
            self.errors_count += 1
            logger.error("Failed to flush batch to MongoDB: %s", e, exc_info=True)
            return 0

    def check_flush(self, force: bool = False) -> None:
        """Checks if flush interval has elapsed."""
        if force or (time.time() - self._last_flush >= self.flush_interval_sec):
            self.flush_buffer()

    def start_consumer(self, max_retries: int = 15, retry_delay: float = 2.0) -> None:
        """Initializes Kafka consumer if not provided, with retry loop."""
        if self.kafka_consumer is None:
            from kafka import KafkaConsumer  # type: ignore[import-untyped]
            last_err: Optional[Exception] = None
            for attempt in range(1, max_retries + 1):
                try:
                    self.kafka_consumer = KafkaConsumer(
                        self.kafka_topic,
                        bootstrap_servers=self.kafka_bootstrap,
                        group_id=self.consumer_group,
                        auto_offset_reset="earliest",
                        enable_auto_commit=True,
                        consumer_timeout_ms=1000
                    )
                    logger.info("Kafka consumer connected to %s topic %s", self.kafka_bootstrap, self.kafka_topic)
                    break
                except Exception as e:
                    last_err = e
                    logger.warning(
                        "Kafka consumer attempt %d/%d to %s failed: %s. Retrying in %.1fs...",
                        attempt, max_retries, self.kafka_bootstrap, e, retry_delay
                    )
                    time.sleep(retry_delay)
            if self.kafka_consumer is None and last_err is not None:
                raise last_err

        self.mongo_store.setup_indexes()

    def stop(self) -> None:
        """Signals shutdown and flushes remaining buffer."""
        self._stop_requested = True
        self.flush_buffer()
        if self.kafka_consumer is not None:
            try:
                self.kafka_consumer.close()
            except Exception as e:
                logger.warning("Error closing Kafka consumer: %s", e)
        self.mongo_store.close()
        logger.info(
            "RawTelemetrySink stopped. Total received=%d, inserted=%d, batches=%d, errors=%d",
            self.total_messages_received, self.total_records_inserted,
            self.batches_inserted, self.errors_count
        )

    def run(self, max_messages: Optional[int] = None) -> None:
        """
        Continuous consumer polling loop.
        """
        self.start_consumer()
        try:
            while not self._stop_requested:
                if self.kafka_consumer is not None:
                    # Poll returns dict: {TopicPartition: [ConsumerRecord]}
                    msg_pack = self.kafka_consumer.poll(timeout_ms=1000)
                    for tp, messages in msg_pack.items():
                        for message in messages:
                            self.process_record(message.value)
                            if max_messages and self.total_messages_received >= max_messages:
                                self.stop()
                                return

                self.check_flush()
        except KeyboardInterrupt:
            logger.info("Interrupted by user.")
        finally:
            self.stop()
