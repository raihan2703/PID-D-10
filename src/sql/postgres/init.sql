-- PostgreSQL Data Warehouse & Live Tables Initialization
-- Executed automatically on postgres container startup

-- 1. Dimensions
CREATE TABLE IF NOT EXISTS dim_location (
    location_key SERIAL PRIMARY KEY,
    location_id VARCHAR(50) UNIQUE NOT NULL,
    floor_number INT NOT NULL,
    zone_type VARCHAR(50) DEFAULT 'MIXED',
    area_sqm FLOAT DEFAULT 1000.0,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_key SERIAL PRIMARY KEY,
    device_id VARCHAR(50) UNIQUE NOT NULL,
    device_type VARCHAR(50) NOT NULL,
    location_key INT REFERENCES dim_location(location_key),
    specifications TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key SERIAL PRIMARY KEY,
    timestamp TIMESTAMP WITH TIME ZONE UNIQUE NOT NULL,
    year INT NOT NULL,
    month INT NOT NULL,
    day INT NOT NULL,
    hour INT NOT NULL,
    day_of_week INT NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dim_alert_type (
    alert_type_key SERIAL PRIMARY KEY,
    alert_code VARCHAR(50) UNIQUE NOT NULL,
    severity VARCHAR(20) NOT NULL,
    description TEXT
);

-- Seed Alert Types
INSERT INTO dim_alert_type (alert_code, severity, description)
VALUES 
    ('ENERGY_ANOMALY', 'WARNING', 'Z-score consumption deviation |z| > 3.0 against 7-day baseline'),
    ('PEAK_DEMAND', 'CRITICAL', 'Total building demand exceeded power contract limit of 450 kW')
ON CONFLICT (alert_code) DO NOTHING;

-- Seed Dimensions for 10 Floors (FLOOR-01 to FLOOR-10) and 30 Devices
DO $$
DECLARE
    f INT;
    loc_k INT;
BEGIN
    FOR f IN 1..10 LOOP
        INSERT INTO dim_location (location_id, floor_number, zone_type, area_sqm)
        VALUES (format('FLOOR-%s', to_char(f, 'FM09')), f, 'OFFICE', 1200.0)
        ON CONFLICT (location_id) DO NOTHING;
        
        SELECT location_key INTO loc_k FROM dim_location WHERE location_id = format('FLOOR-%s', to_char(f, 'FM09'));
        
        INSERT INTO dim_device (device_id, device_type, location_key, specifications)
        VALUES 
            (format('MTR-F%s', to_char(f, 'FM09')), 'smart_meter', loc_k, 'Smart Power Meter Class 0.5'),
            (format('HVAC-F%s', to_char(f, 'FM09')), 'hvac', loc_k, 'Variable Refrigerant Flow HVAC Unit'),
            (format('OCC-F%s', to_char(f, 'FM09')), 'occupancy', loc_k, 'Passive Infrared & CO2 Occupancy Sensor')
        ON CONFLICT (device_id) DO NOTHING;
    END LOOP;
END $$;

-- 2. Fact Tables
CREATE TABLE IF NOT EXISTS fact_reading_hourly (
    reading_key SERIAL PRIMARY KEY,
    time_key INT NOT NULL REFERENCES dim_time(time_key),
    location_key INT NOT NULL REFERENCES dim_location(location_key),
    device_key INT NOT NULL REFERENCES dim_device(device_key),
    avg_power_kw FLOAT,
    max_power_kw FLOAT,
    energy_kwh_delta FLOAT,
    avg_occupancy FLOAT,
    avg_co2_ppm FLOAT,
    avg_temp_c FLOAT,
    kwh_per_person FLOAT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_fact_reading_hourly UNIQUE (time_key, location_key, device_key)
);

CREATE TABLE IF NOT EXISTS fact_alert (
    alert_key SERIAL PRIMARY KEY,
    time_key INT NOT NULL REFERENCES dim_time(time_key),
    location_key INT REFERENCES dim_location(location_key),
    device_key INT REFERENCES dim_device(device_key),
    alert_type_key INT NOT NULL REFERENCES dim_alert_type(alert_type_key),
    measured_value FLOAT NOT NULL,
    threshold_value FLOAT NOT NULL,
    z_score FLOAT,
    duration_minutes INT DEFAULT 15,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dq_audit_log (
    id SERIAL PRIMARY KEY,
    batch_time TIMESTAMP WITH TIME ZONE NOT NULL,
    start_time TIMESTAMP WITH TIME ZONE NOT NULL,
    end_time TIMESTAMP WITH TIME ZONE NOT NULL,
    total_records_ingested INT NOT NULL,
    out_of_range_count INT NOT NULL,
    missing_null_count INT NOT NULL,
    duplicate_count INT NOT NULL,
    energy_drop_count INT NOT NULL DEFAULT 0,
    clean_records_count INT NOT NULL,
    imputed_records_count INT NOT NULL,
    quarantined_records_count INT NOT NULL,
    details TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 3. Streaming Real-Time Sink Tables
CREATE TABLE IF NOT EXISTS live_window_metrics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP WITH TIME ZONE NOT NULL,
    window_end TIMESTAMP WITH TIME ZONE NOT NULL,
    window_duration VARCHAR(20) NOT NULL,
    location_id VARCHAR(50) NOT NULL,
    avg_power_kw FLOAT,
    max_energy_kwh FLOAT,
    avg_occupancy FLOAT,
    avg_temp_c FLOAT,
    avg_co2_ppm FLOAT,
    kwh_per_person FLOAT,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_live_window_metric UNIQUE (window_start, window_end, window_duration, location_id)
);

CREATE TABLE IF NOT EXISTS live_alerts (
    id SERIAL PRIMARY KEY,
    alert_time TIMESTAMP WITH TIME ZONE NOT NULL,
    alert_code VARCHAR(50) NOT NULL,
    severity VARCHAR(20) NOT NULL,
    location_id VARCHAR(50) NOT NULL,
    measured_value FLOAT NOT NULL,
    threshold_value FLOAT NOT NULL,
    z_score FLOAT,
    occupancy FLOAT,
    message TEXT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_live_alert UNIQUE (alert_time, alert_code, location_id)
);
