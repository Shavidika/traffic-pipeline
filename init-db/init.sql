-- Raw traffic readings from sensors
CREATE TABLE IF NOT EXISTS traffic_raw (
    id          SERIAL PRIMARY KEY,
    sensor_id   VARCHAR(10)  NOT NULL,
    event_time  TIMESTAMP    NOT NULL,
    vehicle_count INTEGER    NOT NULL,
    avg_speed   INTEGER      NOT NULL,
    ingested_at TIMESTAMP    DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_sensor_time ON traffic_raw (sensor_id, event_time);

-- 5-minute tumbling window aggregations with Congestion Index
CREATE TABLE IF NOT EXISTS traffic_aggregated (
    id                SERIAL PRIMARY KEY,
    sensor_id         VARCHAR(10)  NOT NULL,
    window_start      TIMESTAMP    NOT NULL,
    window_end        TIMESTAMP    NOT NULL,
    avg_vehicle_count FLOAT        NOT NULL,
    avg_speed         FLOAT        NOT NULL,
    reading_count     INTEGER      NOT NULL,
    congestion_index  FLOAT        NOT NULL,
    created_at        TIMESTAMP    DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agg_sensor_window ON traffic_aggregated (sensor_id, window_start);

-- Critical speed alerts (avg_speed < 10 km/h)
CREATE TABLE IF NOT EXISTS traffic_alerts (
    id            SERIAL PRIMARY KEY,
    sensor_id     VARCHAR(10)  NOT NULL,
    event_time    TIMESTAMP    NOT NULL,
    vehicle_count INTEGER      NOT NULL,
    avg_speed     INTEGER      NOT NULL,
    alert_type    VARCHAR(50)  NOT NULL DEFAULT 'CRITICAL_SPEED',
    created_at    TIMESTAMP    DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alerts_sensor_time ON traffic_alerts (sensor_id, event_time);

-- Nightly Airflow report: peak hour per junction
CREATE TABLE IF NOT EXISTS traffic_reports (
    id              SERIAL PRIMARY KEY,
    report_date     DATE         NOT NULL,
    sensor_id       VARCHAR(10)  NOT NULL,
    peak_hour       INTEGER      NOT NULL,
    total_vehicles  BIGINT       NOT NULL,
    avg_speed       FLOAT        NOT NULL,
    congestion_index FLOAT,
    needs_police    BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMP    DEFAULT NOW(),
    UNIQUE (report_date, sensor_id)
);
