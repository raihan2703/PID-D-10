from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

def get_telemetry_data_schema() -> StructType:
    """Returns the StructType schema for the nested data payload."""
    return StructType([
        StructField("power_kw", DoubleType(), True),
        StructField("energy_kwh", DoubleType(), True),
        StructField("voltage_v", DoubleType(), True),
        StructField("setpoint_c", DoubleType(), True),
        StructField("supply_temp_c", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("people_count", IntegerType(), True),
        StructField("co2_ppm", DoubleType(), True),
    ])

def get_telemetry_schema() -> StructType:
    """Returns the root StructType schema for Kafka telemetry envelopes."""
    return StructType([
        StructField("device_id", StringType(), False),
        StructField("device_type", StringType(), False),
        StructField("location_id", StringType(), False),
        StructField("timestamp", StringType(), False),
        StructField("data", get_telemetry_data_schema(), False),
    ])
