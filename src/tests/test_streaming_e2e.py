import json
from datetime import datetime, timezone
import pytest
from pyspark.sql import SparkSession
from sqlalchemy import text

from src.streaming.main import StreamingApplication
from src.streaming.postgres_sink import PostgresLiveSink


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("TestStreamingE2E")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_streaming_pipeline_e2e(spark, tmp_path):
    db_file = tmp_path / "e2e_live_metrics.db"
    db_url = f"sqlite:///{db_file}"

    app = StreamingApplication(
        spark=spark,
        kafka_bootstrap="dummy:9092",
        db_url=db_url,
    )

    # 1. Prepare raw payload batch containing clean and dirty events across 2 floors
    test_events = [
        # Floor 1: Clean smart meter
        json.dumps({
            "device_id": "MTR-F01",
            "device_type": "smart_meter",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:10Z",
            "data": {"power_kw": 40.0, "energy_kwh": 1000.0, "voltage_v": 220.0},
        }),
        # Floor 1: Clean HVAC
        json.dumps({
            "device_id": "HVAC-F01",
            "device_type": "hvac",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:20Z",
            "data": {"supply_temp_c": 21.0, "status": "ON"},
        }),
        # Floor 1: Clean Occupancy
        json.dumps({
            "device_id": "OCC-F01",
            "device_type": "occupancy",
            "location_id": "FLOOR-01",
            "timestamp": "2026-11-20T10:00:30Z",
            "data": {"people_count": 30, "co2_ppm": 600.0},
        }),
        # Floor 2: Clean smart meter
        json.dumps({
            "device_id": "MTR-F02",
            "device_type": "smart_meter",
            "location_id": "FLOOR-02",
            "timestamp": "2026-11-20T10:00:15Z",
            "data": {"power_kw": 80.0, "energy_kwh": 2000.0, "voltage_v": 220.0},
        }),
        # Floor 2: Dirty smart meter - 0V voltage
        json.dumps({
            "device_id": "MTR-F02-DIRTY1",
            "device_type": "smart_meter",
            "location_id": "FLOOR-02",
            "timestamp": "2026-11-20T10:00:25Z",
            "data": {"power_kw": 85.0, "energy_kwh": 2001.0, "voltage_v": 0.0},
        }),
        # Floor 2: Dirty smart meter - Negative power
        json.dumps({
            "device_id": "MTR-F02-DIRTY2",
            "device_type": "smart_meter",
            "location_id": "FLOOR-02",
            "timestamp": "2026-11-20T10:00:35Z",
            "data": {"power_kw": -10.0, "energy_kwh": 2001.0, "voltage_v": 220.0},
        }),
    ]

    raw_df = spark.createDataFrame([(e,) for e in test_events], ["value"])

    # 2. Execute logical pipeline
    results = app.process_batch_pipeline(raw_df)

    clean_df = results["clean_df"]
    quarantine_df = results["quarantine_df"]
    agg_1m = results["agg_1m"]
    agg_15m = results["agg_15m"]

    # 3. Assert on Quarantine filtering
    assert clean_df.count() == 4
    assert quarantine_df.count() == 2

    quarantine_devices = {r["device_id"] for r in quarantine_df.collect()}
    assert quarantine_devices == {"MTR-F02-DIRTY1", "MTR-F02-DIRTY2"}

    # 4. Write aggregations to database sink
    app.postgres_sink.write_batch(agg_1m, epoch_id=1)
    app.postgres_sink.write_batch(agg_15m, epoch_id=2)

    # 5. Verify database contents
    with app.postgres_sink.engine.connect() as conn:
        # Check the 1-minute window starting at exactly 2026-11-20T10:00:00Z (in local OS tz)
        expected_start = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc).astimezone(
        ).strftime("%Y-%m-%d %H:%M:%S")
        full_window_rows = conn.execute(
            text("SELECT location_id, avg_power_kw, max_energy_kwh, avg_occupancy, avg_temp_c, avg_co2_ppm "
                 "FROM live_window_metrics "
                 "WHERE window_duration = '1 minute' AND window_start LIKE :start_pattern "
                 "ORDER BY location_id"),
            {"start_pattern": f"{expected_start}%"},
        ).fetchall()

        assert len(full_window_rows) == 2
        f1_1m = full_window_rows[0]
        assert f1_1m[0] == "FLOOR-01"
        assert f1_1m[1] == 40.0
        assert f1_1m[2] == 1000.0
        assert f1_1m[3] == 30.0
        assert f1_1m[4] == 21.0
        assert f1_1m[5] == 600.0

        f2_1m = full_window_rows[1]
        assert f2_1m[0] == "FLOOR-02"
        # Only clean reading (80.0 kW) was included, dirty readings were rejected
        assert f2_1m[1] == 80.0
        assert f2_1m[2] == 2000.0

        rows_15m = conn.execute(
            text("SELECT location_id, window_duration FROM live_window_metrics WHERE window_duration = '15 minutes'")
        ).fetchall()
        assert len(rows_15m) >= 2
