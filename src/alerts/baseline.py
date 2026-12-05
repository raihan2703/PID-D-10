from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    create_engine,
    select,
    text,
)

metadata = MetaData()

power_contract_table = Table(
    "power_contract",
    metadata,
    Column("contract_id", String(50), primary_key=True),
    Column("contract_limit_kw", Float, nullable=False),
    Column("description", String(255), nullable=True),
    Column("updated_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
)

baseline_hourly_table = Table(
    "baseline_hourly_consumption",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("location_id", String(50), nullable=False),
    Column("hour", Integer, nullable=False),
    Column("is_weekend", Boolean, nullable=False, default=False),
    Column("mean_power_kw", Float, nullable=False),
    Column("stddev_power_kw", Float, nullable=False),
    Column("updated_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
    UniqueConstraint("location_id", "hour", "is_weekend", name="uq_baseline"),
)


@dataclass
class BaselineProfile:
    location_id: str
    hour: int
    is_weekend: bool
    mean_power_kw: float
    stddev_power_kw: float


class BaselineRepository:
    """
    Repository for loading reference data (Power Contract limit and statistical baselines)
    from MySQL (or SQLite in tests). Falls back to in-memory SQLite if database is unreachable.
    """

    def __init__(self, db_url: str):
        self.db_url = db_url
        try:
            self.engine = create_engine(db_url, pool_pre_ping=True)
            self.init_db()
        except Exception:
            self.engine = create_engine("sqlite:///:memory:")
            self.init_db()
            self.seed_default_data()

    def init_db(self) -> None:
        """Initializes tables if they do not exist."""
        metadata.create_all(self.engine)

    def seed_default_data(self, num_floors: int = 10, default_limit_kw: float = 450.0) -> None:
        """Seeds default contract limit and baseline profiles across floors and 24 hours."""
        with self.engine.begin() as conn:
            # 1. Seed Contract Limit
            existing_contract = conn.execute(
                select(power_contract_table).where(
                    power_contract_table.c.contract_id == "DEFAULT_BUILDING_CONTRACT"
                )
            ).fetchone()
            if not existing_contract:
                conn.execute(
                    power_contract_table.insert().values(
                        contract_id="DEFAULT_BUILDING_CONTRACT",
                        contract_limit_kw=default_limit_kw,
                        description="Building peak demand threshold contract",
                    )
                )

            # 2. Seed Baseline Profiles
            for f in range(1, num_floors + 1):
                loc = f"FLOOR-{f:02d}"
                for h in range(24):
                    # Weekday profile
                    if 8 <= h <= 18:
                        mean_wd = 35.0 + (f * 1.5)
                        std_wd = 4.0
                    else:
                        mean_wd = 8.0 + (f * 0.5)
                        std_wd = 2.0

                    # Weekend profile
                    if 8 <= h <= 18:
                        mean_we = 14.0 + (f * 0.8)
                        std_we = 2.5
                    else:
                        mean_we = 7.0 + (f * 0.4)
                        std_we = 1.5

                    # Check or insert weekday
                    res_wd = conn.execute(
                        select(baseline_hourly_table).where(
                            (baseline_hourly_table.c.location_id == loc)
                            & (baseline_hourly_table.c.hour == h)
                            & (baseline_hourly_table.c.is_weekend == False)
                        )
                    ).fetchone()
                    if not res_wd:
                        conn.execute(
                            baseline_hourly_table.insert().values(
                                location_id=loc,
                                hour=h,
                                is_weekend=False,
                                mean_power_kw=mean_wd,
                                stddev_power_kw=std_wd,
                            )
                        )

                    # Check or insert weekend
                    res_we = conn.execute(
                        select(baseline_hourly_table).where(
                            (baseline_hourly_table.c.location_id == loc)
                            & (baseline_hourly_table.c.hour == h)
                            & (baseline_hourly_table.c.is_weekend == True)
                        )
                    ).fetchone()
                    if not res_we:
                        conn.execute(
                            baseline_hourly_table.insert().values(
                                location_id=loc,
                                hour=h,
                                is_weekend=True,
                                mean_power_kw=mean_we,
                                stddev_power_kw=std_we,
                            )
                        )

    def get_contract_limit_kw(self) -> float:
        """Retrieves the building power contract limit in kW (default 450.0)."""
        with self.engine.connect() as conn:
            row = conn.execute(
                select(power_contract_table.c.contract_limit_kw).where(
                    power_contract_table.c.contract_id == "DEFAULT_BUILDING_CONTRACT"
                )
            ).fetchone()
            if row and row[0] is not None:
                return float(row[0])
        return 450.0

    def load_all_baselines(self) -> Dict[Tuple[str, int, bool], BaselineProfile]:
        """Loads all baseline profiles into an in-memory dictionary keyed by (location_id, hour, is_weekend)."""
        profiles: Dict[Tuple[str, int, bool], BaselineProfile] = {}
        with self.engine.connect() as conn:
            rows = conn.execute(
                select(
                    baseline_hourly_table.c.location_id,
                    baseline_hourly_table.c.hour,
                    baseline_hourly_table.c.is_weekend,
                    baseline_hourly_table.c.mean_power_kw,
                    baseline_hourly_table.c.stddev_power_kw,
                )
            ).fetchall()
            for r in rows:
                key = (str(r[0]), int(r[1]), bool(r[2]))
                profiles[key] = BaselineProfile(
                    location_id=str(r[0]),
                    hour=int(r[1]),
                    is_weekend=bool(r[2]),
                    mean_power_kw=float(r[3]),
                    stddev_power_kw=float(r[4]),
                )
        return profiles

    def get_baseline(
        self,
        location_id: str,
        hour: int,
        is_weekend: bool = False,
        cache: Optional[Dict[Tuple[str, int, bool], BaselineProfile]] = None,
    ) -> BaselineProfile:
        """Retrieves baseline profile for a specific location, hour, and day type."""
        key = (location_id, hour, is_weekend)
        if cache and key in cache:
            return cache[key]

        with self.engine.connect() as conn:
            row = conn.execute(
                select(
                    baseline_hourly_table.c.mean_power_kw,
                    baseline_hourly_table.c.stddev_power_kw,
                ).where(
                    (baseline_hourly_table.c.location_id == location_id)
                    & (baseline_hourly_table.c.hour == hour)
                    & (baseline_hourly_table.c.is_weekend == is_weekend)
                )
            ).fetchone()
            if row:
                return BaselineProfile(
                    location_id=location_id,
                    hour=hour,
                    is_weekend=is_weekend,
                    mean_power_kw=float(row[0]),
                    stddev_power_kw=float(row[1]),
                )

        # Fallback default profile if not yet seeded
        return BaselineProfile(
            location_id=location_id,
            hour=hour,
            is_weekend=is_weekend,
            mean_power_kw=25.0,
            stddev_power_kw=5.0,
        )

    def upsert_baselines(self, profiles: List[BaselineProfile]) -> None:
        """Upserts a list of baseline profiles into the baseline_hourly_consumption table."""
        if not profiles:
            return

        dialect_name = self.engine.dialect.name
        records = [
            {
                "location_id": p.location_id,
                "hour": p.hour,
                "is_weekend": p.is_weekend,
                "mean_power_kw": p.mean_power_kw,
                "stddev_power_kw": p.stddev_power_kw,
            }
            for p in profiles
        ]

        with self.engine.begin() as conn:
            if dialect_name == "mysql":
                from sqlalchemy.dialects.mysql import insert as mysql_insert
                stmt = mysql_insert(baseline_hourly_table).values(records)
                stmt = stmt.on_duplicate_key_update(
                    mean_power_kw=stmt.inserted.mean_power_kw,
                    stddev_power_kw=stmt.inserted.stddev_power_kw,
                )
                conn.execute(stmt)
            elif dialect_name == "sqlite":
                from sqlalchemy.dialects.sqlite import insert as sqlite_insert
                stmt2 = sqlite_insert(baseline_hourly_table).values(records)
                stmt2 = stmt2.on_conflict_do_update(
                    index_elements=["location_id", "hour", "is_weekend"],
                    set_={
                        "mean_power_kw": stmt2.excluded.mean_power_kw,
                        "stddev_power_kw": stmt2.excluded.stddev_power_kw,
                    },
                )
                conn.execute(stmt2)
            elif dialect_name == "postgresql":
                from sqlalchemy.dialects.postgresql import insert as pg_insert
                stmt3 = pg_insert(baseline_hourly_table).values(records)
                stmt3 = stmt3.on_conflict_do_update(
                    constraint="uq_baseline",
                    set_={
                        "mean_power_kw": stmt3.excluded.mean_power_kw,
                        "stddev_power_kw": stmt3.excluded.stddev_power_kw,
                    },
                )
                conn.execute(stmt3)
            else:
                for rec in records:
                    conn.execute(baseline_hourly_table.insert().values(**rec))
