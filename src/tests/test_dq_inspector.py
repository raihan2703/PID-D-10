from datetime import datetime, timezone
import pandas as pd  # type: ignore[import-untyped]
import pytest
from src.warehouse.dq_inspector import DataQualityInspector


def test_dq_inspector_controlled_dirty_data():
    inspector = DataQualityInspector()

    records = []
    base_time = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)

    # 1. Add 20 clean base records (10 Smart Meter, 5 HVAC, 5 Occupancy)
    for i in range(10):
        t = base_time + pd.Timedelta(seconds=i * 10)
        records.append({
            "device_id": "MTR-F01",
            "device_type": "smart_meter",
            "location_id": "FLOOR-01",
            "timestamp": t.isoformat(),
            "data": {"power_kw": 40.0 + i, "energy_kwh": 1000.0 + (i * 0.5), "voltage_v": 220.0},
        })
    for i in range(5):
        t = base_time + pd.Timedelta(seconds=i * 10)
        records.append({
            "device_id": "HVAC-F01",
            "device_type": "hvac",
            "location_id": "FLOOR-01",
            "timestamp": t.isoformat(),
            "data": {"setpoint_c": 22.0, "supply_temp_c": 20.5 + i, "status": "ON"},
        })
    for i in range(5):
        t = base_time + pd.Timedelta(seconds=i * 10)
        records.append({
            "device_id": "OCC-F01",
            "device_type": "occupancy",
            "location_id": "FLOOR-01",
            "timestamp": t.isoformat(),
            "data": {"people_count": 25 + i, "co2_ppm": 450.0 + (i * 10)},
        })

    # 2. Add EXACTLY 10 Out-of-Range records
    # 4 smart meters (0V, 999V, -10kW, 600kW)
    # 3 HVAC (-15C, 95C, -20C)
    # 3 occupancy (-5 people, 600 people, 6000 ppm CO2)
    oor_samples = [
        ("MTR-F02", "smart_meter", "FLOOR-02", {"voltage_v": 0.0, "power_kw": 40.0}),
        ("MTR-F02", "smart_meter", "FLOOR-02", {"voltage_v": 999.0, "power_kw": 40.0}),
        ("MTR-F02", "smart_meter", "FLOOR-02", {"voltage_v": 220.0, "power_kw": -15.0}),
        ("MTR-F02", "smart_meter", "FLOOR-02", {"voltage_v": 220.0, "power_kw": 550.0}),
        ("HVAC-F02", "hvac", "FLOOR-02", {"supply_temp_c": -15.0}),
        ("HVAC-F02", "hvac", "FLOOR-02", {"supply_temp_c": 95.0}),
        ("HVAC-F02", "hvac", "FLOOR-02", {"supply_temp_c": -20.0}),
        ("OCC-F02", "occupancy", "FLOOR-02", {"people_count": -5}),
        ("OCC-F02", "occupancy", "FLOOR-02", {"people_count": 600}),
        ("OCC-F02", "occupancy", "FLOOR-02", {"people_count": 50, "co2_ppm": 6000.0}),
    ]
    for idx, (dev, dev_type, loc, data) in enumerate(oor_samples):
        t = base_time + pd.Timedelta(minutes=15, seconds=idx * 10)
        records.append({
            "device_id": dev,
            "device_type": dev_type,
            "location_id": loc,
            "timestamp": t.isoformat(),
            "data": data,
        })

    # 3. Add EXACTLY 10 Missing/Null records
    # 4 smart meters with null power_kw
    # 3 HVAC with null supply_temp_c
    # 3 occupancy with null people_count
    null_samples = [
        ("MTR-F03", "smart_meter", "FLOOR-03", {"power_kw": None, "voltage_v": 220.0}),
        ("MTR-F03", "smart_meter", "FLOOR-03", {"power_kw": None, "voltage_v": 220.0}),
        ("MTR-F03", "smart_meter", "FLOOR-03", {"power_kw": None, "voltage_v": 220.0}),
        ("MTR-F03", "smart_meter", "FLOOR-03", {"power_kw": None, "voltage_v": 220.0}),
        ("HVAC-F03", "hvac", "FLOOR-03", {"supply_temp_c": None}),
        ("HVAC-F03", "hvac", "FLOOR-03", {"supply_temp_c": None}),
        ("HVAC-F03", "hvac", "FLOOR-03", {"supply_temp_c": None}),
        ("OCC-F03", "occupancy", "FLOOR-03", {"people_count": None, "co2_ppm": 450.0}),
        ("OCC-F03", "occupancy", "FLOOR-03", {"people_count": None, "co2_ppm": 450.0}),
        ("OCC-F03", "occupancy", "FLOOR-03", {"people_count": None, "co2_ppm": 450.0}),
    ]
    for idx, (dev, dev_type, loc, data) in enumerate(null_samples):
        t = base_time + pd.Timedelta(minutes=30, seconds=idx * 10)
        records.append({
            "device_id": dev,
            "device_type": dev_type,
            "location_id": loc,
            "timestamp": t.isoformat(),
            "data": data,
        })

    # 4. Add EXACTLY 5 Duplicate records (duplicating the first 5 clean records)
    for i in range(5):
        records.append(dict(records[i]))

    assert len(records) == 20 + 10 + 10 + 5  # 45 total

    # Flatten and inspect
    df = inspector.flatten_mongo_records(records)
    clean_df, report = inspector.inspect_and_cleanse(df)

    assert report.total_records == 45
    assert report.duplicate_count == 5
    assert report.out_of_range_count == 10
    assert report.missing_null_count == 10
    assert report.quarantined_records_count == 10

    # Ensure no duplicates remain in clean_df
    assert clean_df.duplicated(subset=["device_id", "timestamp"]).sum() == 0

    # Ensure out-of-range records were dropped
    assert (clean_df["voltage_v"] <= 0.0).sum() == 0
    assert (clean_df["voltage_v"] >= 900.0).sum() == 0
    assert (clean_df["power_kw"] < 0.0).sum() == 0
    assert (clean_df["power_kw"] > 500.0).sum() == 0

    # Ensure missing nulls were successfully imputed on each device type's own metrics
    assert clean_df.loc[clean_df["device_type"] == "smart_meter", "power_kw"].isna().sum() == 0
    assert clean_df.loc[clean_df["device_type"] == "hvac", "supply_temp_c"].isna().sum() == 0
    assert clean_df.loc[clean_df["device_type"] == "occupancy", "people_count"].isna().sum() == 0
    # 10 explicitly null primary fields + 4 omitted energy_kwh fields on MTR-F03 null samples
    assert report.imputed_records_count == 14


def test_dq_inspector_energy_drop_detection_and_repair():
    inspector = DataQualityInspector()
    base_time = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)

    # Cumulative sequence with 2 dropped/reset readings (50.0 and 40.0 after 1010.0)
    energies = [1000.0, 1005.0, 1010.0, 50.0, 40.0, 1015.0]
    records = [
        {
            "device_id": "MTR-F01",
            "device_type": "smart_meter",
            "location_id": "FLOOR-01",
            "timestamp": (base_time + pd.Timedelta(minutes=i)).isoformat(),
            "data": {"power_kw": 40.0, "energy_kwh": e, "voltage_v": 220.0},
        }
        for i, e in enumerate(energies)
    ]

    df = inspector.flatten_mongo_records(records)
    clean_df, report = inspector.inspect_and_cleanse(df)

    assert report.total_records == 6
    assert report.energy_drop_count == 2
    assert report.imputed_records_count >= 2
    # Repaired cumulative energy must stay strictly monotonic (>= 1000 and delta == 15.0)
    assert clean_df["energy_kwh"].min() == 1000.0
    assert clean_df["energy_kwh"].max() == 1015.0
    assert (clean_df["energy_kwh"].diff().dropna() >= 0.0).all()
