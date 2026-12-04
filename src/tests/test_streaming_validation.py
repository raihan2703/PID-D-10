import json
import pytest
from pyspark.sql import SparkSession
from src.streaming.schema import get_telemetry_schema
from src.streaming.validation import split_clean_and_quarantine

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("TestStreamingValidation")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()

def test_telemetry_schema_parsing(spark):
    schema = get_telemetry_schema()
    raw_json = json.dumps({
        "device_id": "MTR-F01",
        "device_type": "smart_meter",
        "location_id": "FLOOR-01",
        "timestamp": "2026-11-20T10:00:00Z",
        "data": {
            "power_kw": 45.0,
            "energy_kwh": 10500.0,
            "voltage_v": 220.0
        }
    })
    
    df = spark.createDataFrame([(raw_json,)], ["value"])
    from pyspark.sql import functions as F
    parsed_df = df.select(F.from_json(F.col("value"), schema).alias("payload")).select("payload.*")
    
    row = parsed_df.first()
    assert row is not None
    assert row["device_id"] == "MTR-F01"
    assert row["location_id"] == "FLOOR-01"
    assert row["data"]["power_kw"] == 45.0
    assert row["data"]["voltage_v"] == 220.0

def test_split_clean_and_quarantine(spark):
    schema = get_telemetry_schema()
    samples = [
        # 1. Normal clean reading
        json.dumps({
            "device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": 40.0, "energy_kwh": 10000.0, "voltage_v": 220.0}
        }),
        # 2. Out-of-range: 0V voltage
        json.dumps({
            "device_id": "MTR-F02", "device_type": "smart_meter", "location_id": "FLOOR-02",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": 40.0, "energy_kwh": 10000.0, "voltage_v": 0.0}
        }),
        # 3. Out-of-range: negative power
        json.dumps({
            "device_id": "MTR-F03", "device_type": "smart_meter", "location_id": "FLOOR-03",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": -15.0, "energy_kwh": 10000.0, "voltage_v": 220.0}
        }),
        # 4. Out-of-range: 999V voltage
        json.dumps({
            "device_id": "MTR-F04", "device_type": "smart_meter", "location_id": "FLOOR-04",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"power_kw": 40.0, "energy_kwh": 10000.0, "voltage_v": 999.0}
        }),
        # 5. Clean HVAC
        json.dumps({
            "device_id": "HVAC-F01", "device_type": "hvac", "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:00Z",
            "data": {"setpoint_c": 22.0, "supply_temp_c": 20.0, "status": "ON"}
        })
    ]
    
    from pyspark.sql import functions as F
    df = spark.createDataFrame([(s,) for s in samples], ["value"])
    parsed_df = df.select(F.from_json(F.col("value"), schema).alias("payload")).select("payload.*")
    
    clean_df, quarantine_df = split_clean_and_quarantine(parsed_df)
    
    assert clean_df.count() == 2
    assert quarantine_df.count() == 3
    
    quarantine_ids = {r["device_id"] for r in quarantine_df.collect()}
    assert quarantine_ids == {"MTR-F02", "MTR-F03", "MTR-F04"}
