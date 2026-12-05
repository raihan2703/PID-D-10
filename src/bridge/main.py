import argparse
import logging
import os
import signal
import sys
import time
from typing import Any
from src.bridge.bridge import MqttToKafkaBridge

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("mqtt-kafka-bridge")

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Mosquitto MQTT to Kafka Bridge Worker")
    parser.add_argument("--mqtt-host", default=os.getenv("MQTT_BROKER_HOST", "localhost"), help="MQTT broker host")
    parser.add_argument("--mqtt-port", type=int, default=int(os.getenv("MQTT_BROKER_PORT", "1883")), help="MQTT broker port")
    parser.add_argument("--mqtt-topic", default=os.getenv("MQTT_TOPIC", "building/#"), help="MQTT subscription topic")
    parser.add_argument("--kafka-bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), help="Kafka bootstrap servers")
    parser.add_argument("--kafka-topic", default=os.getenv("KAFKA_TOPIC", "building-telemetry"), help="Kafka target topic")
    return parser.parse_args()

def main() -> None:
    args = parse_args()
    logger.info("Initializing MQTT-to-Kafka Bridge: %s:%d [%s] -> %s [%s]",
                args.mqtt_host, args.mqtt_port, args.mqtt_topic,
                args.kafka_bootstrap, args.kafka_topic)

    bridge = MqttToKafkaBridge(
        mqtt_host=args.mqtt_host,
        mqtt_port=args.mqtt_port,
        mqtt_topic=args.mqtt_topic,
        kafka_bootstrap=args.kafka_bootstrap,
        kafka_topic=args.kafka_topic
    )

    running = True

    def sig_handler(sig: int, frame: Any) -> None:
        nonlocal running
        logger.info("Signal %d received, stopping bridge...", sig)
        running = False
        bridge.stop()

    signal.signal(signal.SIGINT, sig_handler)
    signal.signal(signal.SIGTERM, sig_handler)

    try:
        bridge.start()
        logger.info("Bridge is actively running and forwarding messages...")
        last_forwarded = 0
        while running:
            time.sleep(5.0)
            if bridge.messages_forwarded != last_forwarded:
                logger.info("Bridge status: forwarded=%d, errors=%d",
                            bridge.messages_forwarded, bridge.errors_count)
                last_forwarded = bridge.messages_forwarded
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received.")
    finally:
        bridge.stop()
        logger.info("Bridge shutdown complete.")

if __name__ == "__main__":
    main()

