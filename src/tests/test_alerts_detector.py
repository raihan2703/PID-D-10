from datetime import datetime, timezone
import pytest
from src.alerts.baseline import BaselineRepository
from src.alerts.detector import AnomalyDetector


@pytest.fixture
def detector(tmp_path):
    db_file = tmp_path / "test_baseline_detector.db"
    repo = BaselineRepository(f"sqlite:///{db_file}")
    repo.seed_default_data(num_floors=10, default_limit_kw=450.0)
    return AnomalyDetector(baseline_repo=repo, z_threshold=3.0, contract_limit_kw=450.0)


def test_no_alert_for_normal_readings(detector):
    # Friday 10:00 AM (weekday, hour 10) for FLOOR-01: mean=36.5, std=4.0
    # Measured power: 38.0 kW -> z = (38.0 - 36.5) / 4.0 = 0.375 (well below 3.0)
    records = [{
        "window_start": datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc),
        "window_end": datetime(2026, 11, 20, 10, 15, 0, tzinfo=timezone.utc),
        "window_duration": "15 minutes",
        "location_id": "FLOOR-01",
        "avg_power_kw": 38.0,
        "max_energy_kwh": 1000.0,
        "avg_occupancy": 30.0,
        "avg_temp_c": 22.0,
        "avg_co2_ppm": 500.0,
    }]
    alerts = detector.detect_anomalies(records)
    assert len(alerts) == 0


def test_energy_anomaly_off_peak_zero_occupancy(detector):
    # Friday 02:00 AM (night, hour 2) for FLOOR-03: mean = 8 + 0.5*3 = 9.5, std = 2.0
    # Measured power: 35.0 kW with zero occupancy -> z = (35.0 - 9.5) / 2.0 = 12.75 (> 3.0)
    records = [{
        "window_start": datetime(2026, 11, 20, 2, 0, 0, tzinfo=timezone.utc),
        "window_end": datetime(2026, 11, 20, 2, 15, 0, tzinfo=timezone.utc),
        "window_duration": "15 minutes",
        "location_id": "FLOOR-03",
        "avg_power_kw": 35.0,
        "max_energy_kwh": 500.0,
        "avg_occupancy": 0.0,
        "avg_temp_c": 19.0,
        "avg_co2_ppm": 410.0,
    }]
    alerts = detector.detect_anomalies(records)
    assert len(alerts) == 1
    a = alerts[0]
    assert a["alert_code"] == "ENERGY_ANOMALY"
    assert a["location_id"] == "FLOOR-03"
    assert a["severity"] == "CRITICAL"
    assert a["measured_value"] == 35.0
    assert a["z_score"] == 12.75
    assert a["occupancy"] == 0.0


def test_peak_demand_alert_exceeding_contract_limit(detector):
    # Friday 14:00 PM: 10 floors consuming 50.0 kW each = 500.0 kW total (> 450.0 kW)
    records = []
    dt = datetime(2026, 11, 20, 14, 0, 0, tzinfo=timezone.utc)
    for f in range(1, 11):
        records.append({
            "window_start": dt,
            "window_end": datetime(2026, 11, 20, 14, 15, 0, tzinfo=timezone.utc),
            "window_duration": "15 minutes",
            "location_id": f"FLOOR-{f:02d}",
            "avg_power_kw": 50.0,
            "max_energy_kwh": 2000.0,
            "avg_occupancy": 40.0,
            "avg_temp_c": 22.0,
            "avg_co2_ppm": 600.0,
        })

    alerts = detector.detect_anomalies(records)
    # Must have a PEAK_DEMAND alert
    peak_alerts = [a for a in alerts if a["alert_code"] == "PEAK_DEMAND"]
    assert len(peak_alerts) == 1
    p = peak_alerts[0]
    assert p["location_id"] == "BUILDING"
    assert p["severity"] == "CRITICAL"
    assert p["measured_value"] == 500.0
    assert p["threshold_value"] == 450.0
