import copy
from datetime import datetime, timezone
import pytest
from src.simulator.injector import DirtyDataInjector
from src.simulator.models import DirtyDataConfig, TelemetryEnvelope

@pytest.fixture
def clean_envelope():
    return TelemetryEnvelope(
        device_id="MTR-F01",
        device_type="smart_meter",
        location_id="FLOOR-01",
        timestamp="2026-11-20T10:00:00Z",
        data={
            "power_kw": 42.5,
            "energy_kwh": 10500.0,
            "voltage_v": 220.0
        }
    )

def test_zero_probabilities_leaves_data_clean(clean_envelope):
    config = DirtyDataConfig(p_out_of_range=0.0, p_missing=0.0, p_duplicate=0.0)
    injector = DirtyDataInjector(config, seed=42)
    
    results = injector.inject(clean_envelope)
    assert len(results) == 1
    assert results[0].data == clean_envelope.data
    assert injector.stats.injected_out_of_range == 0
    assert injector.stats.injected_missing == 0
    assert injector.stats.injected_duplicate == 0
    assert injector.stats.total_generated == 1

def test_out_of_range_injection():
    config = DirtyDataConfig(p_out_of_range=1.0, p_missing=0.0, p_duplicate=0.0)
    injector = DirtyDataInjector(config, seed=42)
    
    env_meter = TelemetryEnvelope("MTR-F01", "smart_meter", "FLOOR-01", "2026-11-20T10:00:00Z", {
        "power_kw": 40.0, "energy_kwh": 1000.0, "voltage_v": 220.0
    })
    res = injector.inject(env_meter)
    assert len(res) == 1
    data = res[0].data
    assert (data["voltage_v"] in {0.0, 999.0}) or (data["power_kw"] < 0 or data["power_kw"] > 500.0)
    assert injector.stats.injected_out_of_range == 1

def test_missing_null_injection():
    config = DirtyDataConfig(p_out_of_range=0.0, p_missing=1.0, p_duplicate=0.0)
    injector = DirtyDataInjector(config, seed=42)
    
    env_meter = TelemetryEnvelope("MTR-F01", "smart_meter", "FLOOR-01", "2026-11-20T10:00:00Z", {
        "power_kw": 40.0, "energy_kwh": 1000.0, "voltage_v": 220.0
    })
    res = injector.inject(env_meter)
    assert len(res) == 1
    assert res[0].data["power_kw"] is None
    assert injector.stats.injected_missing == 1

    env_occ = TelemetryEnvelope("OCC-F01", "occupancy", "FLOOR-01", "2026-11-20T10:00:00Z", {
        "people_count": 25, "co2_ppm": 600.0
    })
    res_occ = injector.inject(env_occ)
    assert res_occ[0].data["people_count"] is None
    assert injector.stats.injected_missing == 2

def test_duplicate_injection(clean_envelope):
    config = DirtyDataConfig(p_out_of_range=0.0, p_missing=0.0, p_duplicate=1.0)
    injector = DirtyDataInjector(config, seed=42)
    
    res = injector.inject(clean_envelope)
    assert len(res) == 2
    assert res[0].device_id == res[1].device_id
    assert res[0].timestamp == res[1].timestamp
    assert res[0].data == res[1].data
    assert injector.stats.injected_duplicate == 1

def test_statistical_injection_distribution():
    config = DirtyDataConfig(p_out_of_range=0.10, p_missing=0.10, p_duplicate=0.05)
    injector = DirtyDataInjector(config, seed=42)
    
    total = 500
    for i in range(total):
        env = TelemetryEnvelope("MTR-F01", "smart_meter", "FLOOR-01", f"2026-11-20T10:00:{i%60:02d}Z", {
            "power_kw": 40.0, "energy_kwh": 1000.0 + i, "voltage_v": 220.0
        })
        injector.inject(env)
    
    assert 25 <= injector.stats.injected_out_of_range <= 75
    assert 25 <= injector.stats.injected_missing <= 75
    assert 10 <= injector.stats.injected_duplicate <= 45
    assert injector.stats.total_generated == total


def test_energy_drop_injection(clean_envelope):
    config = DirtyDataConfig(p_out_of_range=0.0, p_missing=0.0, p_duplicate=0.0, p_energy_drop=1.0)
    injector = DirtyDataInjector(config, seed=42)

    res = injector.inject(clean_envelope)
    assert len(res) == 1
    assert res[0].data["energy_kwh"] < clean_envelope.data["energy_kwh"]
    assert res[0].data["energy_kwh"] >= 0.0
    assert injector.stats.injected_energy_drop == 1

