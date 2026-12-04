import json
from unittest.mock import MagicMock
import pytest
from src.simulator.devices import create_building_devices
from src.simulator.generator import TelemetryGenerator
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DirtyDataConfig
from src.simulator.publisher import SimulatorPublisher

def test_publisher_publishes_all_devices_per_step():
    mock_mqtt_client = MagicMock()
    devices = create_building_devices(num_floors=10)
    generator = TelemetryGenerator(seed=42)
    injector = DirtyDataInjector(DirtyDataConfig(0.0, 0.0, 0.0), seed=42)
    
    publisher = SimulatorPublisher(
        devices=devices,
        generator=generator,
        injector=injector,
        mqtt_client=mock_mqtt_client
    )
    
    count = publisher.step()
    assert count == 30
    assert mock_mqtt_client.publish.call_count == 30
    
    args, kwargs = mock_mqtt_client.publish.call_args_list[0]
    topic = args[0]
    payload = json.loads(args[1])
    
    assert topic.startswith("building/floor_")
    assert "device_id" in payload
    assert "device_type" in payload
    assert "location_id" in payload
    assert "timestamp" in payload
    assert "data" in payload

def test_publisher_handles_duplicates():
    mock_mqtt_client = MagicMock()
    devices = create_building_devices(num_floors=2)
    generator = TelemetryGenerator(seed=42)
    injector = DirtyDataInjector(DirtyDataConfig(0.0, 0.0, 1.0), seed=42)
    
    publisher = SimulatorPublisher(
        devices=devices,
        generator=generator,
        injector=injector,
        mqtt_client=mock_mqtt_client
    )
    
    count = publisher.step()
    assert count == 12
    assert mock_mqtt_client.publish.call_count == 12

def test_publisher_run_with_max_iterations():
    mock_mqtt_client = MagicMock()
    devices = create_building_devices(num_floors=1)
    generator = TelemetryGenerator(seed=42)
    injector = DirtyDataInjector(DirtyDataConfig(0.0, 0.0, 0.0), seed=42)
    
    publisher = SimulatorPublisher(
        devices=devices,
        generator=generator,
        injector=injector,
        mqtt_client=mock_mqtt_client,
        interval_seconds=0.01
    )
    
    rounds = publisher.run(max_iterations=3)
    assert rounds == 3
    assert mock_mqtt_client.publish.call_count == 9

