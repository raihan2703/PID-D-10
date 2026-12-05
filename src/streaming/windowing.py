from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

def prepare_telemetry_stream(df: DataFrame, watermark_delay: str = "1 minute") -> DataFrame:
    """
    Parses ISO timestamp into event_time TimestampType and applies watermark
    if running in a streaming context.
    """
    prepared = (
        df.withColumn("event_time", F.to_timestamp(F.col("timestamp")))
        .filter(F.col("event_time").isNotNull() & F.col("location_id").isNotNull())
    )
    if df.isStreaming:
        prepared = prepared.withWatermark("event_time", watermark_delay)
    return prepared

def _parse_window_hours(window_duration: str) -> float:
    """Converts a Spark window duration string (e.g. '1 minute', '15 minutes') to hours."""
    parts = window_duration.strip().lower().split()
    if not parts:
        return 1.0 / 60.0
    try:
        val = float(parts[0])
    except ValueError:
        return 1.0 / 60.0
    unit = parts[1] if len(parts) > 1 else "minute"
    if "hour" in unit:
        return val
    if "second" in unit:
        return val / 3600.0
    return val / 60.0


def compute_windowed_aggregates(
    df: DataFrame,
    window_duration: str = "1 minute",
    slide_duration: Optional[str] = None,
) -> DataFrame:
    """
    Computes windowed streaming aggregations grouped by time window and location_id (floor).
    Aggregates:
    - avg_power_kw: average active power
    - max_energy_kwh: accumulated consumption
    - avg_occupancy: average people count
    - avg_temp_c: average HVAC supply temperature
    - avg_co2_ppm: average CO2 level
    - kwh_per_person: energy consumption per occupant ratio in the window
    """
    if "event_time" not in df.columns:
        df = df.withColumn("event_time", F.to_timestamp(F.col("timestamp")))

    window_col = (
        F.window(F.col("event_time"), window_duration, slide_duration)
        if slide_duration
        else F.window(F.col("event_time"), window_duration)
    )
    duration_hours = _parse_window_hours(window_duration)

    raw_delta_kwh = F.max(F.col("data.energy_kwh")) - F.min(F.col("data.energy_kwh"))
    effective_kwh = F.when(raw_delta_kwh > 0.0, raw_delta_kwh).otherwise(
        F.avg(F.col("data.power_kw")) * F.lit(duration_hours)
    )
    avg_occ_raw = F.avg(F.col("data.people_count"))
    kwh_per_person_col = F.when(
        avg_occ_raw.isNotNull() & (avg_occ_raw > 0.0) & effective_kwh.isNotNull(),
        F.round(effective_kwh / avg_occ_raw, 4),
    ).otherwise(F.lit(None).cast("double"))

    aggregated = (
        df.groupBy(window_col.alias("window"), F.col("location_id"))
        .agg(
            F.round(F.avg(F.col("data.power_kw")), 2).alias("avg_power_kw"),
            F.round(F.max(F.col("data.energy_kwh")), 2).alias("max_energy_kwh"),
            F.round(avg_occ_raw, 1).alias("avg_occupancy"),
            F.round(F.avg(F.col("data.supply_temp_c")), 2).alias("avg_temp_c"),
            F.round(F.avg(F.col("data.co2_ppm")), 2).alias("avg_co2_ppm"),
            kwh_per_person_col.alias("kwh_per_person"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.lit(window_duration).alias("window_duration"),
            F.col("location_id"),
            F.col("avg_power_kw"),
            F.col("max_energy_kwh"),
            F.col("avg_occupancy"),
            F.col("avg_temp_c"),
            F.col("avg_co2_ppm"),
            F.col("kwh_per_person"),
        )
    )
    return aggregated
