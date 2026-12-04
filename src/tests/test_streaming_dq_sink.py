import json
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sqlalchemy import create_engine, text

from src.streaming.dq_sink import StreamingDQSink
from src.streaming.schema import get_telemetry_schema


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("TestStreamingDQSink")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_streaming_dq_sink_audits_live_dirty_data_and_cross_batch_drops(spark, tmp_path):
    db_file = tmp_path / "streaming_dq.db"
    db_url = f"sqlite:///{db_file}"
    sink = StreamingDQSink(db_url)
    schema = get_telemetry_schema()

    # Batch 1: probe (skipped) + 2 clean + 1 out-of-range + 1 missing + 1 duplicate
    batch1_json = [
        json.dumps({"device_id": "__probe__", "device_type": "probe", "location_id": "PROBE", "timestamp": "1970-01-01T00:00:00Z", "data": {}}),
        json.dumps({"device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01", "timestamp": "2026-11-25T01:00:01Z", "data": {"power_kw": 30.0, "energy_kwh": 10500.0, "voltage_v": 220.0}}),
        json.dumps({"device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01", "timestamp": "2026-11-25T01:00:01Z", "data": {"power_kw": 30.0, "energy_kwh": 10500.0, "voltage_v": 220.0}}),
        json.dumps({"device_id": "MTR-F02", "device_type": "smart_meter", "location_id": "FLOOR-02", "timestamp": "2026-11-25T01:00:02Z", "data": {"power_kw": 35.0, "energy_kwh": 11000.0, "voltage_v": 999.0}}),
        json.dumps({"device_id": "MTR-F03", "device_type": "smart_meter", "location_id": "FLOOR-03", "timestamp": "2026-11-25T01:00:03Z", "data": {"power_kw": None, "energy_kwh": 11500.0, "voltage_v": 220.0}}),
    ]
    df1 = (
        spark.createDataFrame([(s,) for s in batch1_json], ["value"])
        .select(F.from_json(F.col("value"), schema).alias("payload"))
        .select("payload.*")
    )
    report1 = sink.write_batch(df1, epoch_id=1)
    assert report1 is not None
    assert report1.total_records == 4  # __probe__ excluded
    assert report1.duplicate_count == 1
    assert report1.out_of_range_count == 1
    assert report1.missing_null_count == 1
    assert report1.energy_drop_count == 0

    # Batch 2: MTR-F01 drops to 120.0 (cross-batch energy drop vs 10500.0 in Batch 1!)
    batch2_json = [
        json.dumps({"device_id": "MTR-F01", "device_type": "smart_meter", "location_id": "FLOOR-01", "timestamp": "2026-11-25T01:00:31Z", "data": {"power_kw": 31.0, "energy_kwh": 120.0, "voltage_v": 220.0}}),
    ]
    df2 = (
        spark.createDataFrame([(s,) for s in batch2_json], ["value"])
        .select(F.from_json(F.col("value"), schema).alias("payload"))
        .select("payload.*")
    )
    report2 = sink.write_batch(df2, epoch_id=2)
    assert report2 is not None
    assert report2.total_records == 1
    assert report2.energy_drop_count == 1

    engine = create_engine(db_url)
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT total_records_ingested, out_of_range_count, missing_null_count, duplicate_count, energy_drop_count FROM dq_audit_log ORDER BY id ASC")
        ).fetchall()
        assert len(rows) == 2
        assert rows[0] == (4, 1, 1, 1, 0)
        assert rows[1] == (1, 0, 0, 0, 1)
