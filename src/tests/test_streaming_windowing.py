import json
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.streaming.schema import get_telemetry_schema
from src.streaming.windowing import compute_windowed_aggregates, prepare_telemetry_stream

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("TestStreamingWindowing")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()

def test_compute_windowed_aggregates(spark):
    schema = get_telemetry_schema()
    samples = [
        # Floor 1 records at 10:00:10
        json.dumps({
            "device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:10Z",
            "data": {"power_kw": 50.0, "energy_kwh": 1000.0, "voltage_v": 220.0}
        }),
        json.dumps({
            "device_id": "HVAC-F01", "device_type": "hvac", "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:20Z",
            "data": {"supply_temp_c": 21.5, "status": "ON"}
        }),
        json.dumps({
            "device_id": "OCC-F01", "device_type": "occupancy", "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:30Z",
            "data": {"people_count": 25, "co2_ppm": 550.0}
        }),
        # Floor 1 second meter record at 10:00:40 (same 1-minute window)
        json.dumps({
            "device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:40Z",
            "data": {"power_kw": 70.0, "energy_kwh": 1002.5, "voltage_v": 220.0}
        }),
        # Floor 2 record in the same window
        json.dumps({
            "device_id": "MTR-F02", "device_type": "smart_meter", "location_id": "FLOOR-02",
            "timestamp": "2026-11-20T10:00:15Z",
            "data": {"power_kw": 80.0, "energy_kwh": 2000.0, "voltage_v": 220.0}
        }),
    ]

    df = spark.createDataFrame([(s,) for s in samples], ["value"])
    parsed_df = df.select(F.from_json(F.col("value"), schema).alias("payload")).select("payload.*")
    prepared_df = prepare_telemetry_stream(parsed_df)

    # 1-minute window aggregation
    agg_1m = compute_windowed_aggregates(prepared_df, window_duration="1 minute")
    results = agg_1m.collect()

    assert len(results) == 2
    by_loc = {r["location_id"]: r for r in results}

    assert "FLOOR-01" in by_loc
    assert "FLOOR-02" in by_loc

    f1 = by_loc["FLOOR-01"]
    assert f1["window_duration"] == "1 minute"
    # avg_power_kw: (50 + 70) / 2 = 60.0
    assert f1["avg_power_kw"] == 60.0
    # max_energy_kwh: max(1000, 1002.5) = 1002.5
    assert f1["max_energy_kwh"] == 1002.5
    assert f1["avg_occupancy"] == 25.0
    assert f1["avg_temp_c"] == 21.5
    assert f1["avg_co2_ppm"] == 550.0
    assert f1["kwh_per_person"] == 0.1

    f2 = by_loc["FLOOR-02"]
    assert f2["avg_power_kw"] == 80.0
    assert f2["max_energy_kwh"] == 2000.0

def test_compute_15m_sliding_window(spark):
    schema = get_telemetry_schema()
    sample = json.dumps({
        "device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01",
        "timestamp": "2026-11-20T10:05:00Z",
        "data": {"power_kw": 45.0, "energy_kwh": 1500.0, "voltage_v": 220.0}
    })
    df = spark.createDataFrame([(sample,)], ["value"])
    parsed_df = df.select(F.from_json(F.col("value"), schema).alias("payload")).select("payload.*")
    prepared_df = prepare_telemetry_stream(parsed_df)

    agg_15m = compute_windowed_aggregates(prepared_df, window_duration="15 minutes", slide_duration="1 minute")
    rows = agg_15m.collect()
    assert len(rows) >= 1
    assert rows[0]["window_duration"] == "15 minutes"
    assert rows[0]["avg_power_kw"] == 45.0
