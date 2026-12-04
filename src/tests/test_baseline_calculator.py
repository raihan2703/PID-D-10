from datetime import datetime, timedelta, timezone
import pytest
from sqlalchemy import create_engine, select, text

from src.alerts.baseline import BaselineRepository
from src.warehouse.baseline_calculator import RollingBaselineCalculator
from src.warehouse.schema import (
    dim_location_table,
    dim_time_table,
    fact_reading_hourly_table,
    init_warehouse_schema,
)


@pytest.fixture
def db_paths(tmp_path):
    pg_file = tmp_path / "test_pg_warehouse.db"
    mysql_file = tmp_path / "test_mysql_baselines.db"
    return f"sqlite:///{pg_file}", f"sqlite:///{mysql_file}"


def test_calculate_rolling_baselines(db_paths):
    pg_url, mysql_url = db_paths
    init_warehouse_schema(pg_url)

    engine = create_engine(pg_url)
    ref_time = datetime(2026, 11, 20, 0, 0, 0, tzinfo=timezone.utc)

    # Populate 3 days of hourly facts for FLOOR-01 and FLOOR-02
    with engine.begin() as conn:
        conn.execute(
            dim_location_table.insert().values([
                {"location_id": "FLOOR-01", "floor_number": 1, "zone_type": "MIXED", "area_sqm": 1000.0},
                {"location_id": "FLOOR-02", "floor_number": 2, "zone_type": "MIXED", "area_sqm": 1000.0},
            ])
        )

        for d in range(3):
            for h in range(24):
                dt = ref_time - timedelta(days=d, hours=h)
                t_res = conn.execute(
                    dim_time_table.insert().values(
                        timestamp=dt,
                        year=dt.year,
                        month=dt.month,
                        day=dt.day,
                        hour=dt.hour,
                        day_of_week=dt.weekday(),
                        is_weekend=(dt.weekday() >= 5),
                    )
                )
                t_key = t_res.inserted_primary_key[0] if t_res.inserted_primary_key else (d * 24 + h + 1)

                # Floor 1 at hour 10: power is ~40 kW
                p1 = 40.0 + d
                conn.execute(
                    fact_reading_hourly_table.insert().values(
                        time_key=t_key,
                        location_key=1,
                        device_key=1,
                        avg_power_kw=p1,
                        max_power_kw=p1 * 1.1,
                        energy_kwh_delta=p1,
                    )
                )

                # Floor 2 at hour 10: power is ~60 kW
                p2 = 60.0 + (d * 2)
                conn.execute(
                    fact_reading_hourly_table.insert().values(
                        time_key=t_key,
                        location_key=2,
                        device_key=2,
                        avg_power_kw=p2,
                        max_power_kw=p2 * 1.1,
                        energy_kwh_delta=p2,
                    )
                )

    calculator = RollingBaselineCalculator(pg_url=pg_url, mysql_url=mysql_url)
    profiles = calculator.update_mysql_baselines(days=7, as_of=ref_time)

    assert len(profiles) > 0
    by_key = {(p.location_id, p.hour, p.is_weekend): p for p in profiles}

    # FLOOR-01 hour 10 weekday: values were 40, 41, 42 -> mean = 41.0, std = 1.0
    # Note: ref_time is Friday, so 3 days includes Friday, Thursday, Wednesday (all weekdays)
    assert ("FLOOR-01", 10, False) in by_key
    f1_10 = by_key[("FLOOR-01", 10, False)]
    assert f1_10.mean_power_kw == 41.0
    assert f1_10.stddev_power_kw == 1.0

    # Assert MySQL baseline table was updated
    my_engine = create_engine(mysql_url)
    with my_engine.connect() as conn:
        rows = conn.execute(
            text("SELECT location_id, hour, mean_power_kw, stddev_power_kw FROM baseline_hourly_consumption WHERE location_id='FLOOR-01' AND hour=10")
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][0] == "FLOOR-01"
        assert rows[0][1] == 10
        assert rows[0][2] == 41.0
