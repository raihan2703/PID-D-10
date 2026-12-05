from typing import Tuple
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

def is_out_of_range_condition() -> Column:
    """
    Returns a PySpark Column condition that evaluates to True
    if a telemetry record contains invalid / out-of-range physical values.
    """
    # 1. Missing required root identifiers
    missing_root = (
        F.col("device_id").isNull()
        | F.col("timestamp").isNull()
        | F.col("location_id").isNull()
        | F.col("data").isNull()
    )

    # 2. Voltage out of range (e.g. 0V or 999V, normal ~220V)
    bad_voltage = (
        F.col("data.voltage_v").isNotNull()
        & ((F.col("data.voltage_v") <= 0.0) | (F.col("data.voltage_v") >= 900.0))
    )

    # 3. Active power out of range (negative or unrealistic > 500 kW)
    bad_power = (
        F.col("data.power_kw").isNotNull()
        & ((F.col("data.power_kw") < 0.0) | (F.col("data.power_kw") > 500.0))
    )

    # 3b. Cumulative energy cannot be negative
    bad_energy = (
        F.col("data.energy_kwh").isNotNull()
        & (F.col("data.energy_kwh") < 0.0)
    )

    # 4. Supply temperature out of physical bounds (-10°C to 90°C)
    bad_temp = (
        F.col("data.supply_temp_c").isNotNull()
        & ((F.col("data.supply_temp_c") < -10.0) | (F.col("data.supply_temp_c") > 90.0))
    )

    # 5. People count negative or absurdly high (> 500 per floor sensor)
    bad_occupancy = (
        F.col("data.people_count").isNotNull()
        & ((F.col("data.people_count") < 0) | (F.col("data.people_count") > 500))
    )

    # 6. CO2 ppm out of physical bounds (< 200 ppm or > 5000 ppm)
    bad_co2 = (
        F.col("data.co2_ppm").isNotNull()
        & ((F.col("data.co2_ppm") < 200.0) | (F.col("data.co2_ppm") > 5000.0))
    )

    return missing_root | bad_voltage | bad_power | bad_energy | bad_temp | bad_occupancy | bad_co2

def split_clean_and_quarantine(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """
    Splits the parsed telemetry DataFrame into (clean_df, quarantine_df)
    based on physical data validity rules.
    """
    quarantine_cond = is_out_of_range_condition()
    clean_df = df.filter(~quarantine_cond)
    quarantine_df = df.filter(quarantine_cond)
    return clean_df, quarantine_df

def prepare_quarantine_for_kafka(df: DataFrame) -> DataFrame:
    """
    Prepares a quarantine DataFrame for writing back to Kafka topic `telemetry-quarantine`.
    Formats key as device_id and value as JSON string.
    """
    return df.select(
        F.col("device_id").cast("string").alias("key"),
        F.to_json(F.struct("*")).alias("value"),
    )
