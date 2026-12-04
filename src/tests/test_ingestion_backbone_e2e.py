import json
from unittest.mock import MagicMock
from src.bridge.bridge import MqttToKafkaBridge
from src.simulator.devices import create_building_devices
from src.simulator.generator import TelemetryGenerator
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DirtyDataConfig
from src.simulator.publisher import SimulatorPublisher

def test_full_backbone_simulator_to_bridge_to_kafka_flow():
    """
    Validates end-to-end flow:
    30 devices simulated -> dirty data injection -> MQTT publish -> Bridge receive -> Kafka send.
    """
    mock_kafka_producer = MagicMock()
    kafka_records = []
    
    def mock_send(topic, key, value):
        kafka_records.append({"topic": topic, "key": key, "value": value})
        future = MagicMock()
        return future
    
    mock_kafka_producer.send.side_effect = mock_send

    bridge = MqttToKafkaBridge(
        kafka_producer=mock_kafka_producer,
        mqtt_topic="building/#",
        kafka_topic="building-telemetry"
    )

    mock_mqtt_client = MagicMock()
    def mock_mqtt_publish(topic, payload, qos=1):
        msg = MagicMock()
        msg.topic = topic
        msg.payload = payload.encode("utf-8") if isinstance(payload, str) else payload
        bridge.on_mqtt_message(mock_mqtt_client, None, msg)
    
    mock_mqtt_client.publish.side_effect = mock_mqtt_publish

    devices = create_building_devices(num_floors=10)
    assert len(devices) == 30

    dirty_config = DirtyDataConfig(
        p_out_of_range=0.10,
        p_missing=0.10,
        p_duplicate=0.05
    )
    generator = TelemetryGenerator(seed=123)
    injector = DirtyDataInjector(dirty_config, seed=123)

    publisher = SimulatorPublisher(
        devices=devices,
        generator=generator,
        injector=injector,
        mqtt_client=mock_mqtt_client
    )

    sent_count = publisher.step()
    assert sent_count >= 30

    assert bridge.messages_forwarded == sent_count
    assert bridge.errors_count == 0
    assert len(kafka_records) == sent_count

    device_types_seen = set()
    floors_seen = set()

    for record in kafka_records:
        assert record["topic"] == "building-telemetry"
        key_str = record["key"].decode("utf-8")
        val = json.loads(record["value"].decode("utf-8"))

        assert val["device_id"] == key_str
        assert "location_id" in val
        assert "timestamp" in val
        assert "data" in val
        assert isinstance(val["data"], dict)

        device_types_seen.add(val["device_type"])
        floors_seen.add(val["location_id"])

    assert device_types_seen == {"smart_meter", "hvac", "occupancy"}
    assert len(floors_seen) == 10

    assert injector.stats.total_generated == 30
    assert injector.stats.injected_out_of_range > 0 or injector.stats.injected_missing > 0

