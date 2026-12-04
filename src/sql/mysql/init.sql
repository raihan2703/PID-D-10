-- MySQL Master Database Initialization for Smart Building System

CREATE DATABASE IF NOT EXISTS smart_building_master;
USE smart_building_master;

-- Power Contract Table (Building-wide power limit)
CREATE TABLE IF NOT EXISTS power_contract (
    contract_id VARCHAR(50) PRIMARY KEY,
    contract_limit_kw DOUBLE NOT NULL,
    description VARCHAR(255),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO power_contract (contract_id, contract_limit_kw, description)
VALUES ('DEFAULT_BUILDING_CONTRACT', 450.0, 'Building peak demand threshold contract')
ON DUPLICATE KEY UPDATE contract_limit_kw = 450.0;

-- Statistical Baseline Table (Mean and StdDev per floor, hour, day type)
CREATE TABLE IF NOT EXISTS baseline_hourly_consumption (
    id INT AUTO_INCREMENT PRIMARY KEY,
    location_id VARCHAR(50) NOT NULL,
    hour INT NOT NULL,
    is_weekend BOOLEAN NOT NULL DEFAULT FALSE,
    mean_power_kw DOUBLE NOT NULL,
    stddev_power_kw DOUBLE NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY uq_baseline (location_id, hour, is_weekend)
);

-- Seed default baseline profiles for 10 floors across 24 hours
-- Weekday (is_weekend = FALSE): Daytime (8-18) ~40kW (std=4), Night ~10kW (std=2)
-- Weekend (is_weekend = TRUE): Daytime ~15kW (std=2.5), Night ~8kW (std=1.5)
DELIMITER //
CREATE PROCEDURE IF NOT EXISTS seed_default_baselines()
BEGIN
    DECLARE f INT DEFAULT 1;
    DECLARE h INT DEFAULT 0;
    DECLARE loc VARCHAR(50);
    DECLARE m_kw DOUBLE;
    DECLARE s_kw DOUBLE;

    WHILE f <= 10 DO
        SET loc = CONCAT('FLOOR-', LPAD(f, 2, '0'));
        SET h = 0;
        WHILE h < 24 DO
            -- Weekday
            IF h BETWEEN 8 AND 18 THEN
                SET m_kw = 35.0 + (f * 1.5);
                SET s_kw = 4.0;
            ELSE
                SET m_kw = 8.0 + (f * 0.5);
                SET s_kw = 2.0;
            END IF;
            INSERT INTO baseline_hourly_consumption (location_id, hour, is_weekend, mean_power_kw, stddev_power_kw)
            VALUES (loc, h, FALSE, m_kw, s_kw)
            ON DUPLICATE KEY UPDATE mean_power_kw = m_kw, stddev_power_kw = s_kw;

            -- Weekend
            IF h BETWEEN 8 AND 18 THEN
                SET m_kw = 14.0 + (f * 0.8);
                SET s_kw = 2.5;
            ELSE
                SET m_kw = 7.0 + (f * 0.4);
                SET s_kw = 1.5;
            END IF;
            INSERT INTO baseline_hourly_consumption (location_id, hour, is_weekend, mean_power_kw, stddev_power_kw)
            VALUES (loc, h, TRUE, m_kw, s_kw)
            ON DUPLICATE KEY UPDATE mean_power_kw = m_kw, stddev_power_kw = s_kw;

            SET h = h + 1;
        END WHILE;
        SET f = f + 1;
    END WHILE;
END //
DELIMITER ;

CALL seed_default_baselines();
