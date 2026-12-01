from datetime import datetime, timezone
import pytest
from src.simulator.devices import create_building_devices
from src.simulator.generator import TelemetryGenerator
from src.simulator.models import DeviceConfig, DeviceType

@pytest.fixture
def generator():
    return TelemetryGenerator(seed=42)

def test_telemetry_envelope_contract(generator):
    devices = create_building_devices(num_floors=2)
    dt = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)
    
    for dev in devices:
        envelope = generator.generate_reading(dev, dt=dt)
        assert envelope.device_id == dev.device_id
        assert envelope.device_type == dev.device_type.value
        assert envelope.location_id == dev.location_id
        assert envelope.timestamp == dt.isoformat().replace("+00:00", "Z")
        assert isinstance(envelope.data, dict)

def test_smart_meter_normal_ranges(generator):
    dev = DeviceConfig(
        device_id="MTR-F01",
        device_type=DeviceType.SMART_METER,
        location_id="FLOOR-01",
        floor_number=1
    )
    dt = datetime(2026, 11, 20, 12, 0, 0, tzinfo=timezone.utc)
    
    readings = [generator.generate_reading(dev, dt=dt) for _ in range(30)]
    for r in readings:
        data = r.data
        assert 5.0 <= data["power_kw"] <= 80.0
        assert 210.0 <= data["voltage_v"] <= 230.0
        assert isinstance(data["energy_kwh"], (int, float))

def test_energy_kwh_monotonicity(generator):
    dev = DeviceConfig(
        device_id="MTR-F01",
        device_type=DeviceType.SMART_METER,
        location_id="FLOOR-01",
        floor_number=1
    )
    t1 = datetime(2026, 11, 20, 8, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 20, 8, 0, 1, tzinfo=timezone.utc)
    
    r1 = generator.generate_reading(dev, dt=t1)
    r2 = generator.generate_reading(dev, dt=t2)
    
    assert r2.data["energy_kwh"] >= r1.data["energy_kwh"]

def test_hvac_normal_ranges(generator):
    dev = DeviceConfig(
        device_id="HVAC-F01",
        device_type=DeviceType.HVAC,
        location_id="FLOOR-01",
        floor_number=1
    )
    dt = datetime(2026, 11, 20, 14, 0, 0, tzinfo=timezone.utc)
    readings = [generator.generate_reading(dev, dt=dt) for _ in range(30)]
    
    for r in readings:
        data = r.data
        assert 18.0 <= data["setpoint_c"] <= 26.0
        assert 16.0 <= data["supply_temp_c"] <= 28.0
        assert data["status"] in {"ON", "OFF"}

def test_occupancy_normal_ranges(generator):
    dev = DeviceConfig(
        device_id="OCC-F01",
        device_type=DeviceType.OCCUPANCY,
        location_id="FLOOR-01",
        floor_number=1
    )
    dt = datetime(2026, 11, 20, 11, 0, 0, tzinfo=timezone.utc)
    readings = [generator.generate_reading(dev, dt=dt) for _ in range(30)]
    
    for r in readings:
        data = r.data
        assert isinstance(data["people_count"], int)
        assert 0 <= data["people_count"] <= 150
        assert 400.0 <= data["co2_ppm"] <= 1500.0

def test_diurnal_pattern_difference(generator):
    peak_time = datetime(2026, 11, 20, 11, 0, 0, tzinfo=timezone.utc)
    off_peak_time = datetime(2026, 11, 22, 2, 0, 0, tzinfo=timezone.utc)
    
    mtr_dev = DeviceConfig("MTR-F01", DeviceType.SMART_METER, "FLOOR-01", 1)
    occ_dev = DeviceConfig("OCC-F01", DeviceType.OCCUPANCY, "FLOOR-01", 1)
    hvac_dev = DeviceConfig("HVAC-F01", DeviceType.HVAC, "FLOOR-01", 1)
    
    peak_mtr = generator.generate_reading(mtr_dev, dt=peak_time)
    off_peak_mtr = generator.generate_reading(mtr_dev, dt=off_peak_time)
    
    peak_occ = generator.generate_reading(occ_dev, dt=peak_time)
    off_peak_occ = generator.generate_reading(occ_dev, dt=off_peak_time)
    
    peak_hvac = generator.generate_reading(hvac_dev, dt=peak_time)
    off_peak_hvac = generator.generate_reading(hvac_dev, dt=off_peak_time)
    
    assert peak_mtr.data["power_kw"] > off_peak_mtr.data["power_kw"]
    assert peak_occ.data["people_count"] > off_peak_occ.data["people_count"]
    assert peak_hvac.data["status"] == "ON"
    assert off_peak_hvac.data["status"] == "OFF"

