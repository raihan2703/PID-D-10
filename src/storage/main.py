import argparse
import logging
import os
import signal
import sys
from typing import Any
from src.storage.mongo import MongoTelemetryStore
from src.storage.raw_sink import RawTelemetrySink

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("raw-telemetry-sink")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Dedicated Raw Telemetry Archival Consumer (Kafka to MongoDB)")
    parser.add_argument("--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), help="Kafka bootstrap servers")
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "building-telemetry"), help="Kafka topic to consume from")
    parser.add_argument("--group-id", default=os.getenv("KAFKA_GROUP_ID", "raw-telemetry-archiver"), help="Kafka consumer group ID")
    parser.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://localhost:27017"), help="MongoDB connection URI")
    parser.add_argument("--mongo-db", default=os.getenv("MONGO_DB", "smart_building"), help="MongoDB database name")
    parser.add_argument("--mongo-collection", default=os.getenv("MONGO_COLLECTION", "raw_telemetry"), help="MongoDB collection name")
    parser.add_argument("--batch-size", type=int, default=int(os.getenv("BATCH_SIZE", "50")), help="Batch insertion size")
    parser.add_argument("--flush-interval", type=float, default=float(os.getenv("FLUSH_INTERVAL_SEC", "2.0")), help="Flush interval in seconds")
    return parser.parse_args()

def main() -> None:
    args = parse_args()
    logger.info("Starting Dedicated Raw Telemetry Sink: Kafka [%s:%s] -> MongoDB [%s/%s]",
                args.kafka_bootstrap, args.kafka_topic, args.mongo_uri, args.mongo_collection)

    mongo_store = MongoTelemetryStore(
        mongo_uri=args.mongo_uri,
        db_name=args.mongo_db,
        collection_name=args.mongo_collection
    )

    sink = RawTelemetrySink(
        mongo_store=mongo_store,
        kafka_bootstrap=args.kafka_bootstrap,
        kafka_topic=args.kafka_topic,
        consumer_group=args.group_id,
        batch_size=args.batch_size,
        flush_interval_sec=args.flush_interval
    )

    def sig_handler(sig: int, frame: Any) -> None:
        logger.info("Signal %d received, stopping raw sink...", sig)
        sink.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, sig_handler)
    signal.signal(signal.SIGTERM, sig_handler)

    sink.run()

if __name__ == "__main__":
    main()
