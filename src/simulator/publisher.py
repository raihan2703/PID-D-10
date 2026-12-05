from dataclasses import asdict
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any, List, Optional
from src.simulator.devices import get_device_topic
from src.simulator.generator import TelemetryGenerator
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DeviceConfig

logger = logging.getLogger(__name__)

class SimulatorPublisher:
    """
    Manages publishing simulated telemetry for all building devices to Mosquitto MQTT broker.
    """
    def __init__(
        self,
        devices: List[DeviceConfig],
        generator: TelemetryGenerator,
        injector: DirtyDataInjector,
        mqtt_client: Optional[Any] = None,
        broker_host: str = "localhost",
        broker_port: int = 1883,
        interval_seconds: float = 1.0,
        qos: int = 1
    ):
        self.devices = devices
        self.generator = generator
        self.injector = injector
        self.mqtt_client = mqtt_client
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.interval_seconds = interval_seconds
        self.qos = qos
        self.total_published = 0
        self._stop_requested = False

    def connect(self) -> None:
        """Connects to MQTT broker if client not already initialized."""
        if self.mqtt_client is None:
            import paho.mqtt.client as mqtt  # type: ignore[import-untyped]
            self.mqtt_client = mqtt.Client(client_id="smart-building-simulator")
            self.mqtt_client.connect(self.broker_host, self.broker_port, keepalive=60)
            self.mqtt_client.loop_start()
            logger.info("Connected to MQTT broker at %s:%d", self.broker_host, self.broker_port)

    def disconnect(self) -> None:
        """Disconnects MQTT client gracefully."""
        if self.mqtt_client is not None:
            try:
                self.mqtt_client.loop_stop()
                self.mqtt_client.disconnect()
            except Exception as e:
                logger.warning("Error disconnecting MQTT: %s", e)

    def step(self, dt: Optional[datetime] = None) -> int:
        """
        Generates and publishes one round of telemetry for all devices.
        Returns total number of messages sent (including duplicates).
        """
        step_published = 0
        if dt is None:
            dt = datetime.now().astimezone()

        for device in self.devices:
            topic = get_device_topic(device)
            raw_env = self.generator.generate_reading(device, dt=dt)
            envelopes = self.injector.inject(raw_env)

            for env in envelopes:
                payload_str = json.dumps(asdict(env))
                if self.mqtt_client is not None:
                    self.mqtt_client.publish(topic, payload_str, qos=self.qos)
                step_published += 1

        self.total_published += step_published
        return step_published

    def stop(self) -> None:
        """Signals the run loop to terminate."""
        self._stop_requested = True

    def run(self, max_iterations: Optional[int] = None) -> int:
        """
        Continuously publishes telemetry at interval_seconds until stopped or max_iterations reached.
        Returns total iterations completed.
        """
        iterations = 0
        try:
            while not self._stop_requested:
                self.step()
                iterations += 1
                if max_iterations is not None and iterations >= max_iterations:
                    break
                time.sleep(self.interval_seconds)
        except KeyboardInterrupt:
            logger.info("Simulator interrupted by user.")
        return iterations

