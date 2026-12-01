from datetime import datetime, timedelta, timezone
from typing import List, Optional
import pandas as pd  # type: ignore[import-untyped]
from sqlalchemy import create_engine, select

from src.alerts.baseline import BaselineProfile, BaselineRepository
from src.warehouse.schema import (
    dim_location_table,
    dim_time_table,
    fact_reading_hourly_table,
)


class RollingBaselineCalculator:
    """
    Analyzes historical consumption trends (default: last 7 days) from PostgreSQL
    fact_reading_hourly, computes statistical baselines (mean and stddev) per floor,
    hour, and day type, and updates the reference table in MySQL.
    """

    def __init__(self, pg_url: str, mysql_url: str):
        self.pg_url = pg_url
        self.mysql_url = mysql_url
        self.pg_engine = create_engine(pg_url, pool_pre_ping=True)
        self.baseline_repo = BaselineRepository(mysql_url)

    def calculate_baselines(
        self, days: int = 7, as_of: Optional[datetime] = None
    ) -> List[BaselineProfile]:
        """
        Calculates baseline mean (μ) and standard deviation (σ) per floor for each hour
        and day classification over the trailing N-day window.
        """
        ref_time = as_of or datetime.now(timezone.utc)
        cutoff = ref_time - timedelta(days=days)

        query = (
            select(
                dim_location_table.c.location_id,
                dim_time_table.c.hour,
                dim_time_table.c.is_weekend,
                fact_reading_hourly_table.c.avg_power_kw,
            )
            .select_from(
                fact_reading_hourly_table.join(
                    dim_time_table,
                    fact_reading_hourly_table.c.time_key == dim_time_table.c.time_key,
                ).join(
                    dim_location_table,
                    fact_reading_hourly_table.c.location_key == dim_location_table.c.location_key,
                )
            )
            .where(
                (dim_time_table.c.timestamp >= cutoff)
                & (fact_reading_hourly_table.c.avg_power_kw.isnot(None))
            )
        )

        with self.pg_engine.connect() as conn:
            df = pd.read_sql(query, conn)

        if df.empty:
            return []

        profiles: List[BaselineProfile] = []
        grouped = df.groupby(["location_id", "hour", "is_weekend"])["avg_power_kw"]

        for (loc_id, hr, is_wknd), series in grouped:
            mean_val = float(series.mean())
            # Sample stddev if at least 2 samples, else default to 2.0
            std_val = float(series.std(ddof=1)) if len(series) >= 2 else 2.0
            if pd.isna(std_val) or std_val < 0.5:
                std_val = 2.0

            profiles.append(
                BaselineProfile(
                    location_id=str(loc_id),
                    hour=int(hr),
                    is_weekend=bool(is_wknd),
                    mean_power_kw=round(mean_val, 2),
                    stddev_power_kw=round(std_val, 2),
                )
            )

        return profiles

    def update_mysql_baselines(
        self, days: int = 7, as_of: Optional[datetime] = None
    ) -> List[BaselineProfile]:
        """
        Calculates rolling baselines from PostgreSQL and upserts them to MySQL
        baseline_hourly_consumption table.
        """
        profiles = self.calculate_baselines(days=days, as_of=as_of)
        if profiles:
            self.baseline_repo.upsert_baselines(profiles)
        return profiles
