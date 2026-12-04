from datetime import datetime, timezone
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from sqlalchemy import create_engine, text
from src.streaming.postgres_sink import PostgresLiveSink

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("TestPostgresLiveSink")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()

@pytest.fixture
def sqlite_sink(tmp_path):
    db_file = tmp_path / "test_live_metrics.db"
    db_url = f"sqlite:///{db_file}"
    return PostgresLiveSink(db_url)

def test_init_db(sqlite_sink):
    with sqlite_sink.engine.connect() as conn:
        res = conn.execute(text("SELECT name FROM sqlite_master WHERE type='table' AND name='live_window_metrics'")).fetchall()
        assert len(res) == 1
        assert res[0][0] == "live_window_metrics"

def test_write_batch_and_upsert(spark, sqlite_sink):
    schema = StructType([
        StructField("window_start", TimestampType(), False),
        StructField("window_end", TimestampType(), False),
        StructField("window_duration", StringType(), False),
        StructField("location_id", StringType(), False),
        StructField("avg_power_kw", DoubleType(), True),
        StructField("max_energy_kwh", DoubleType(), True),
        StructField("avg_occupancy", DoubleType(), True),
        StructField("avg_temp_c", DoubleType(), True),
        StructField("avg_co2_ppm", DoubleType(), True),
    ])

    dt1 = datetime(2026, 11, 20, 10, 0, 0, tzinfo=timezone.utc)
    dt2 = datetime(2026, 11, 20, 10, 1, 0, tzinfo=timezone.utc)

    rows1 = [
        (dt1, dt2, "1 minute", "FLOOR-01", 45.0, 1000.0, 20.0, 22.0, 450.0),
        (dt1, dt2, "1 minute", "FLOOR-02", 60.0, 2000.0, 35.0, 23.0, 500.0),
    ]
    df1 = spark.createDataFrame(rows1, schema)

    # First write
    sqlite_sink.write_batch(df1, epoch_id=1)

    with sqlite_sink.engine.connect() as conn:
        res = conn.execute(text("SELECT location_id, avg_power_kw FROM live_window_metrics ORDER BY location_id")).fetchall()
        assert len(res) == 2
        assert res[0] == ("FLOOR-01", 45.0)
        assert res[1] == ("FLOOR-02", 60.0)

    # Upsert with updated values for FLOOR-01
    rows2 = [
        (dt1, dt2, "1 minute", "FLOOR-01", 55.5, 1005.0, 22.0, 21.5, 460.0),
    ]
    df2 = spark.createDataFrame(rows2, schema)
    sqlite_sink.write_batch(df2, epoch_id=2)

    with sqlite_sink.engine.connect() as conn:
        res = conn.execute(text("SELECT location_id, avg_power_kw, max_energy_kwh FROM live_window_metrics ORDER BY location_id")).fetchall()
        assert len(res) == 2
        assert res[0] == ("FLOOR-01", 55.5, 1005.0)
        assert res[1] == ("FLOOR-02", 60.0, 2000.0)

def test_as_foreach_batch_sink(spark, sqlite_sink):
    schema = StructType([
        StructField("window_start", TimestampType(), False),
        StructField("window_end", TimestampType(), False),
        StructField("window_duration", StringType(), False),
        StructField("location_id", StringType(), False),
        StructField("avg_power_kw", DoubleType(), True),
        StructField("max_energy_kwh", DoubleType(), True),
        StructField("avg_occupancy", DoubleType(), True),
        StructField("avg_temp_c", DoubleType(), True),
        StructField("avg_co2_ppm", DoubleType(), True),
    ])
    dt1 = datetime(2026, 11, 20, 10, 15, 0, tzinfo=timezone.utc)
    dt2 = datetime(2026, 11, 20, 10, 30, 0, tzinfo=timezone.utc)

    df = spark.createDataFrame([(dt1, dt2, "15 minutes", "FLOOR-05", 120.0, 5000.0, 50.0, 20.0, 600.0)], schema)
    sink_fn = sqlite_sink.as_foreach_batch_sink()
    sink_fn(df, 0)

    with sqlite_sink.engine.connect() as conn:
        res = conn.execute(text("SELECT location_id, window_duration, avg_power_kw FROM live_window_metrics WHERE location_id='FLOOR-05'")).fetchall()
        assert len(res) == 1
        assert res[0] == ("FLOOR-05", "15 minutes", 120.0)
