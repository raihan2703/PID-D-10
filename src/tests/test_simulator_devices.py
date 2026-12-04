import pytest
from src.simulator.devices import create_building_devices, get_device_topic
from src.simulator.models import DeviceConfig, DeviceType

def test_creates_exactly_30_devices():
    devices = create_building_devices(num_floors=10)
    assert len(devices) == 30

def test_devices_distribution_across_floors():
    devices = create_building_devices(num_floors=10)
    
    smart_meters = [d for d in devices if d.device_type == DeviceType.SMART_METER]
    hvacs = [d for d in devices if d.device_type == DeviceType.HVAC]
    occupancies = [d for d in devices if d.device_type == DeviceType.OCCUPANCY]
    
    assert len(smart_meters) == 10
    assert len(hvacs) == 10
    assert len(occupancies) == 10
    
    floors = {f"FLOOR-{i:02d}" for i in range(1, 11)}
    assert {d.location_id for d in smart_meters} == floors
    assert {d.location_id for d in hvacs} == floors
    assert {d.location_id for d in occupancies} == floors

def test_device_id_format():
    devices = create_building_devices(num_floors=10)
    dev_map = {d.device_id: d for d in devices}
    
    assert "MTR-F03" in dev_map
    assert dev_map["MTR-F03"].location_id == "FLOOR-03"
    assert dev_map["MTR-F03"].device_type == DeviceType.SMART_METER
    
    assert "HVAC-F10" in dev_map
    assert dev_map["HVAC-F10"].location_id == "FLOOR-10"
    assert dev_map["HVAC-F10"].device_type == DeviceType.HVAC

    assert "OCC-F01" in dev_map
    assert dev_map["OCC-F01"].location_id == "FLOOR-01"
    assert dev_map["OCC-F01"].device_type == DeviceType.OCCUPANCY

def test_mqtt_topic_hierarchy():
    dev = DeviceConfig(
        device_id="MTR-F03",
        device_type=DeviceType.SMART_METER,
        location_id="FLOOR-03",
        floor_number=3
    )
    topic = get_device_topic(dev)
    assert topic == "building/floor_03/smart_meter/MTR-F03"
    assert dev.topic == "building/floor_03/smart_meter/MTR-F03"

