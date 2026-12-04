from datetime import datetime, timezone
import mongomock
import pytest
from sqlalchemy import create_engine, text

from src.scripts.seed_historical_data import seed_all_historical_data


def test_seed_historical_backfill_and_analytical_queries(tmp_path):
    pg_file = tmp_path / "backfill_dwh.db"
    mysql_file = tmp_path / "backfill_mysql.db"

    pg_url = f"sqlite:///{pg_file}"
    mysql_url = f"sqlite:///{mysql_file}"

    mock_client = mongomock.MongoClient()

    as_of = datetime(2026, 11, 20, 0, 0, 0, tzinfo=timezone.utc)

    # 1. Run the bootstrap backfill
    counts = seed_all_historical_data(
        mongo_uri="mongodb://dummy:27017",
        mongo_db_name="smart_building",
        pg_url=pg_url,
        mysql_url=mysql_url,
        num_floors=10,
        num_days=7,
        as_of=as_of,
        mongo_client=mock_client,
    )

    # 10 floors * 7 days * 24 hours = 1680 fact records
    assert counts["fact_readings"] == 1680
    assert counts["mongo_raw_telemetry"] > 0
    assert counts["mysql_baselines"] > 0

    # 2. Verify MongoDB raw_telemetry collection
    col = mock_client["smart_building"]["raw_telemetry"]
    assert col.count_documents({}) == counts["mongo_raw_telemetry"]

    # 3. Verify PostgreSQL Data Warehouse & Historical Analysis Query Contract (Seam 4)
    pg_engine = create_engine(pg_url)
    with pg_engine.connect() as conn:
        # Check dimensions
        loc_count = conn.execute(text("SELECT count(*) FROM dim_location")).scalar()
        assert loc_count == 10

        dev_count = conn.execute(text("SELECT count(*) FROM dim_device")).scalar()
        assert dev_count == 30

        time_count = conn.execute(text("SELECT count(*) FROM dim_time")).scalar()
        assert time_count == 168

        # Query 1: Identifying the most wasteful floor over the 7-day backfill span
        wasteful_floor_query = text("""
            SELECT dl.location_id, SUM(frh.energy_kwh_delta) as total_kwh
            FROM fact_reading_hourly frh
            JOIN dim_location dl ON frh.location_key = dl.location_key
            GROUP BY dl.location_id
            ORDER BY total_kwh DESC
            LIMIT 1
        """)
        top_floor = conn.execute(wasteful_floor_query).fetchone()
        assert top_floor is not None
        # Higher floor numbers are generated with higher power consumption
        assert top_floor[0] == "FLOOR-10"
        assert top_floor[1] > 0

        # Query 2: Peak violation hours (historical alerts from fact_alert)
        alert_query = text("""
            SELECT dt.hour, count(*) as alert_count
            FROM fact_alert fa
            JOIN dim_time dt ON fa.time_key = dt.time_key
            GROUP BY dt.hour
            ORDER BY alert_count DESC
        """)
        alert_hours = conn.execute(alert_query).fetchall()
        assert len(alert_hours) >= 1

        # Query 3: Average kWh per person over the backfill span
        kwh_per_person_query = text("""
            SELECT AVG(kwh_per_person) as avg_kwh_pp
            FROM fact_reading_hourly
            WHERE kwh_per_person IS NOT NULL
        """)
        avg_kwh_pp = conn.execute(kwh_per_person_query).scalar()
        assert avg_kwh_pp is not None
        assert avg_kwh_pp > 0.0

        # Query 4: Audit log reflects real controlled dirty data detection
        audit_row = conn.execute(text("""
            SELECT total_records_ingested, out_of_range_count, missing_null_count, duplicate_count, energy_drop_count
            FROM dq_audit_log
            ORDER BY id DESC LIMIT 1
        """)).fetchone()
        assert audit_row is not None
        assert audit_row[0] == 870
        assert audit_row[1] == 10
        assert audit_row[2] == 10
        assert audit_row[3] == 5
        assert audit_row[4] == 5

    # 4. Verify MySQL Baseline Repository
    my_engine = create_engine(mysql_url)
    with my_engine.connect() as conn:
        profile_count = conn.execute(text("SELECT count(*) FROM baseline_hourly_consumption")).scalar()
        assert profile_count > 0
        limit = conn.execute(text("SELECT contract_limit_kw FROM power_contract")).scalar()
        assert limit == 450.0
