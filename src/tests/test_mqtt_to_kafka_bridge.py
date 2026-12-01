import json
from unittest.mock import MagicMock
import pytest
from src.bridge.bridge import MqttToKafkaBridge

@pytest.fixture
def mock_clients():
    mqtt_client = MagicMock()
    kafka_producer = MagicMock()
    return mqtt_client, kafka_producer

def test_bridge_subscribes_on_connect(mock_clients):
    mqtt_client, kafka_producer = mock_clients
    bridge = MqttToKafkaBridge(
        mqtt_client=mqtt_client,
        kafka_producer=kafka_producer,
        mqtt_topic="building/#",
        kafka_topic="building-telemetry"
    )
    
    bridge.on_mqtt_connect(mqtt_client, None, {}, 0)
    mqtt_client.subscribe.assert_called_once_with("building/#")

def test_bridge_forwards_valid_message(mock_clients):
    mqtt_client, kafka_producer = mock_clients
    bridge = MqttToKafkaBridge(
        mqtt_client=mqtt_client,
        kafka_producer=kafka_producer,
        mqtt_topic="building/#",
        kafka_topic="building-telemetry"
    )
    
    payload = {
        "device_id": "MTR-F03",
        "device_type": "smart_meter",
        "location_id": "FLOOR-03",
        "timestamp": "2026-11-20T10:00:00Z",
        "data": {"power_kw": 45.2, "energy_kwh": 12000.0, "voltage_v": 221.0}
    }
    
    msg = MagicMock()
    msg.topic = "building/floor_03/smart_meter/MTR-F03"
    msg.payload = json.dumps(payload).encode("utf-8")
    
    bridge.on_mqtt_message(mqtt_client, None, msg)
    
    assert bridge.messages_forwarded == 1
    assert bridge.errors_count == 0
    kafka_producer.send.assert_called_once_with(
        "building-telemetry",
        key=b"MTR-F03",
        value=json.dumps(payload).encode("utf-8")
    )

def test_bridge_handles_malformed_json_gracefully(mock_clients):
    mqtt_client, kafka_producer = mock_clients
    bridge = MqttToKafkaBridge(
        mqtt_client=mqtt_client,
        kafka_producer=kafka_producer,
        mqtt_topic="building/#",
        kafka_topic="building-telemetry"
    )
    
    msg = MagicMock()
    msg.topic = "building/floor_03/smart_meter/MTR-F03"
    msg.payload = b"not-a-valid-json{"
    
    bridge.on_mqtt_message(mqtt_client, None, msg)
    
    assert bridge.messages_forwarded == 0
    assert bridge.errors_count == 1
    kafka_producer.send.assert_not_called()

def test_bridge_handles_producer_exception_gracefully(mock_clients):
    mqtt_client, kafka_producer = mock_clients
    kafka_producer.send.side_effect = RuntimeError("Kafka broker down")
    
    bridge = MqttToKafkaBridge(
        mqtt_client=mqtt_client,
        kafka_producer=kafka_producer,
        mqtt_topic="building/#",
        kafka_topic="building-telemetry"
    )
    
    payload = {"device_id": "HVAC-F01", "data": {}}
    msg = MagicMock()
    msg.topic = "building/floor_01/hvac/HVAC-F01"
    msg.payload = json.dumps(payload).encode("utf-8")
    
    bridge.on_mqtt_message(mqtt_client, None, msg)
    
    assert bridge.messages_forwarded == 0
    assert bridge.errors_count == 1

