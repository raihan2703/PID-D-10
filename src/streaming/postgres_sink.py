from datetime import datetime
from typing import Any, Callable, Dict, List, Optional
from pyspark.sql import DataFrame
from sqlalchemy import (
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    UniqueConstraint,
    create_engine,
    text,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

metadata = MetaData()

live_window_metrics_table = Table(
    "live_window_metrics",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("window_start", DateTime(timezone=True), nullable=False),
    Column("window_end", DateTime(timezone=True), nullable=False),
    Column("window_duration", String(20), nullable=False),
    Column("location_id", String(50), nullable=False),
    Column("avg_power_kw", Float, nullable=True),
    Column("max_energy_kwh", Float, nullable=True),
    Column("avg_occupancy", Float, nullable=True),
    Column("avg_temp_c", Float, nullable=True),
    Column("avg_co2_ppm", Float, nullable=True),
    Column("kwh_per_person", Float, nullable=True),
    Column("updated_at", DateTime(timezone=True), server_default=text("CURRENT_TIMESTAMP")),
    UniqueConstraint(
        "window_start", "window_end", "window_duration", "location_id",
        name="uq_live_window_metric",
    ),
)


class PostgresLiveSink:
    """
    Sink for writing streaming windowed aggregates to PostgreSQL (or SQLite for testing).
    Supports upsert semantics on (window_start, window_end, window_duration, location_id).
    """

    def __init__(self, db_url: str):
        self.db_url = db_url
        self.engine = create_engine(db_url, pool_pre_ping=True)
        self.init_db()

    def init_db(self) -> None:
        """Creates the required tables if they do not exist."""
        metadata.create_all(self.engine)
        with self.engine.begin() as conn:
            if self.engine.dialect.name == "postgresql":
                conn.execute(text(
                    "ALTER TABLE live_window_metrics ADD COLUMN IF NOT EXISTS kwh_per_person FLOAT;"
                ))
            elif self.engine.dialect.name == "sqlite":
                cols = {row[1] for row in conn.execute(text("PRAGMA table_info(live_window_metrics)")).fetchall()}
                if "kwh_per_person" not in cols:
                    conn.execute(text(
                        "ALTER TABLE live_window_metrics ADD COLUMN kwh_per_person FLOAT"
                    ))

    def write_batch(self, batch_df: DataFrame, epoch_id: int = 0) -> None:
        """
        Micro-batch writer function compatible with PySpark Structured Streaming foreachBatch.
        """
        rows = batch_df.collect()
        if not rows:
            return

        records: List[Dict[str, Any]] = []
        for r in rows:
            rec = r.asDict()
            # Ensure window_start and window_end are valid datetimes
            if isinstance(rec.get("window_start"), str):
                rec["window_start"] = datetime.fromisoformat(rec["window_start"].replace("Z", "+00:00"))
            if isinstance(rec.get("window_end"), str):
                rec["window_end"] = datetime.fromisoformat(rec["window_end"].replace("Z", "+00:00"))
            rec.setdefault("kwh_per_person", None)
            records.append(rec)

        dialect_name = self.engine.dialect.name
        with self.engine.begin() as conn:
            if dialect_name == "postgresql":
                pg_stmt = pg_insert(live_window_metrics_table).values(records)
                pg_stmt = pg_stmt.on_conflict_do_update(
                    constraint="uq_live_window_metric",
                    set_={
                        "avg_power_kw": pg_stmt.excluded.avg_power_kw,
                        "max_energy_kwh": pg_stmt.excluded.max_energy_kwh,
                        "avg_occupancy": pg_stmt.excluded.avg_occupancy,
                        "avg_temp_c": pg_stmt.excluded.avg_temp_c,
                        "avg_co2_ppm": pg_stmt.excluded.avg_co2_ppm,
                        "kwh_per_person": pg_stmt.excluded.kwh_per_person,
                        "updated_at": text("CURRENT_TIMESTAMP"),
                    },
                )
                conn.execute(pg_stmt)
            elif dialect_name == "sqlite":
                sqlite_stmt = sqlite_insert(live_window_metrics_table).values(records)
                sqlite_stmt = sqlite_stmt.on_conflict_do_update(
                    index_elements=["window_start", "window_end", "window_duration", "location_id"],
                    set_={
                        "avg_power_kw": sqlite_stmt.excluded.avg_power_kw,
                        "max_energy_kwh": sqlite_stmt.excluded.max_energy_kwh,
                        "avg_occupancy": sqlite_stmt.excluded.avg_occupancy,
                        "avg_temp_c": sqlite_stmt.excluded.avg_temp_c,
                        "avg_co2_ppm": sqlite_stmt.excluded.avg_co2_ppm,
                        "kwh_per_person": sqlite_stmt.excluded.kwh_per_person,
                        "updated_at": text("CURRENT_TIMESTAMP"),
                    },
                )
                conn.execute(sqlite_stmt)
            else:
                for rec in records:
                    conn.execute(live_window_metrics_table.insert().values(**rec))

        dur = records[0].get("window_duration", "1m") if records else "1m"
        print(f"⚡ [Streaming Micro-batch {epoch_id}] Wrote {len(records)} live metrics to PostgreSQL ({dur} window)")

    def as_foreach_batch_sink(self) -> Callable[[DataFrame, int], None]:
        """Returns a callable for Spark foreachBatch(sink_func)."""
        def sink(batch_df: DataFrame, epoch_id: int) -> None:
            self.write_batch(batch_df, epoch_id)
        return sink
