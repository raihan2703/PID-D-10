import json
import logging
import time
from typing import Any, Optional

logger = logging.getLogger(__name__)

class MqttToKafkaBridge:
    """
    Consumes IoT telemetry messages from Mosquitto MQTT broker and
    forwards them to Apache Kafka topic building-telemetry.
    """
    def __init__(
        self,
        mqtt_client: Optional[Any] = None,
        kafka_producer: Optional[Any] = None,
        mqtt_host: str = "localhost",
        mqtt_port: int = 1883,
        mqtt_topic: str = "building/#",
        kafka_bootstrap: str = "localhost:9092",
        kafka_topic: str = "building-telemetry"
    ):
        self.mqtt_client = mqtt_client
        self.kafka_producer = kafka_producer
        self.mqtt_host = mqtt_host
        self.mqtt_port = mqtt_port
        self.mqtt_topic = mqtt_topic
        self.kafka_bootstrap = kafka_bootstrap
        self.kafka_topic = kafka_topic
        
        self.messages_forwarded = 0
        self.errors_count = 0
        self._running = False

    def on_mqtt_connect(self, client: Any, userdata: Any, flags: Any, rc: int) -> None:
        if rc == 0:
            logger.info("Connected to MQTT broker. Subscribing to topic: %s", self.mqtt_topic)
            client.subscribe(self.mqtt_topic)
        else:
            logger.error("MQTT connection failed with code: %d", rc)

    def on_mqtt_message(self, client: Any, userdata: Any, msg: Any) -> None:
        try:
            raw_payload = msg.payload
            if isinstance(raw_payload, str):
                raw_bytes = raw_payload.encode("utf-8")
                data = json.loads(raw_payload)
            else:
                raw_bytes = bytes(raw_payload)
                data = json.loads(raw_bytes.decode("utf-8"))

            device_id = data.get("device_id")
            if not device_id:
                device_id = msg.topic.split("/")[-1] if msg.topic else "unknown"

            key_bytes = str(device_id).encode("utf-8")

            if self.kafka_producer is not None:
                future = self.kafka_producer.send(
                    self.kafka_topic,
                    key=key_bytes,
                    value=raw_bytes
                )
                if hasattr(future, "add_errback"):
                    def on_send_error(err: Exception) -> None:
                        self.errors_count += 1
                        logger.error("Async Kafka delivery failure for %s: %s", device_id, err)
                    future.add_errback(on_send_error)

            self.messages_forwarded += 1
            logger.debug("Forwarded %s to Kafka topic %s", device_id, self.kafka_topic)

        except Exception as e:
            self.errors_count += 1
            logger.error("Failed to forward MQTT message from %s: %s", getattr(msg, "topic", "unknown"), e, exc_info=True)

    def start(self, max_retries: int = 15, retry_delay: float = 2.0) -> None:
        """Initializes producers/clients and begins processing with broker retry."""
        if self.kafka_producer is None:
            from kafka import KafkaProducer  # type: ignore[import-untyped]
            last_err: Optional[Exception] = None
            for attempt in range(1, max_retries + 1):
                try:
                    self.kafka_producer = KafkaProducer(
                        bootstrap_servers=self.kafka_bootstrap,
                        acks="all",
                        retries=5
                    )
                    logger.info("KafkaProducer connected to %s", self.kafka_bootstrap)
                    break
                except Exception as e:
                    last_err = e
                    logger.warning(
                        "KafkaProducer attempt %d/%d to %s failed: %s. Retrying in %.1fs...",
                        attempt, max_retries, self.kafka_bootstrap, e, retry_delay
                    )
                    time.sleep(retry_delay)
            if self.kafka_producer is None and last_err is not None:
                raise last_err

        if self.mqtt_client is None:
            import paho.mqtt.client as mqtt  # type: ignore[import-untyped]
            self.mqtt_client = mqtt.Client(client_id="mqtt-to-kafka-bridge")
            self.mqtt_client.on_connect = self.on_mqtt_connect
            self.mqtt_client.on_message = self.on_mqtt_message
            last_mqtt_err: Optional[Exception] = None
            for attempt in range(1, max_retries + 1):
                try:
                    self.mqtt_client.connect(self.mqtt_host, self.mqtt_port, keepalive=60)
                    self.mqtt_client.loop_start()
                    logger.info("MQTT Client connected to %s:%d", self.mqtt_host, self.mqtt_port)
                    break
                except Exception as e:
                    last_mqtt_err = e
                    logger.warning(
                        "MQTT connection attempt %d/%d to %s:%d failed: %s. Retrying in %.1fs...",
                        attempt, max_retries, self.mqtt_host, self.mqtt_port, e, retry_delay
                    )
                    time.sleep(retry_delay)
            if self.mqtt_client is None and last_mqtt_err is not None:
                raise last_mqtt_err

        self._running = True

    def stop(self) -> None:
        """Gracefully shuts down bridge."""
        self._running = False
        if self.mqtt_client is not None:
            try:
                self.mqtt_client.loop_stop()
                self.mqtt_client.disconnect()
            except Exception as e:
                logger.warning("Error stopping MQTT: %s", e)

        if self.kafka_producer is not None:
            try:
                self.kafka_producer.flush()
                self.kafka_producer.close()
            except Exception as e:
                logger.warning("Error stopping Kafka producer: %s", e)
        logger.info("Bridge stopped. Total forwarded: %d, errors: %d", self.messages_forwarded, self.errors_count)

