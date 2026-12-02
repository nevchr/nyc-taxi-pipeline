CREATE TABLE IF NOT EXISTS taxi_zones (
    location_id INTEGER PRIMARY KEY,
    borough VARCHAR NOT NULL,
    zone VARCHAR NOT NULL,
    service_zone VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS load_runs (
    run_id UUID PRIMARY KEY,
    source_month VARCHAR NOT NULL,
    operation VARCHAR NOT NULL,
    source_file VARCHAR NOT NULL,
    source_url VARCHAR NOT NULL,
    expected_sha256 VARCHAR NOT NULL,
    lookup_sha256 VARCHAR NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
    finished_at TIMESTAMPTZ,
    status VARCHAR NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')),
    source_rows BIGINT,
    accepted_rows BIGINT,
    rejected_rows BIGINT,
    flagged_rows BIGINT,
    hourly_rows BIGINT,
    error VARCHAR
);

CREATE TABLE IF NOT EXISTS published_months (
    source_month VARCHAR PRIMARY KEY,
    run_id UUID NOT NULL
);

CREATE TABLE IF NOT EXISTS rejected_trips (
    source_month VARCHAR NOT NULL,
    source_row BIGINT NOT NULL,
    reason VARCHAR NOT NULL,
    PRIMARY KEY (source_month, source_row)
);

CREATE TABLE IF NOT EXISTS hourly_pickup_zone (
    source_month VARCHAR NOT NULL CHECK (source_month = strftime(pickup_hour, '%Y-%m')),
    pickup_hour TIMESTAMP NOT NULL,
    pickup_zone_id INTEGER NOT NULL REFERENCES taxi_zones(location_id),
    trip_count BIGINT NOT NULL CHECK (trip_count > 0),
    fare_count BIGINT NOT NULL,
    fare_sum_usd DECIMAL(38,2),
    total_count BIGINT NOT NULL,
    total_sum_usd DECIMAL(38,2),
    flagged_count BIGINT NOT NULL,
    unusual_duration_count BIGINT NOT NULL,
    special_zone_count BIGINT NOT NULL,
    negative_amount_count BIGINT NOT NULL,
    missing_amount_count BIGINT NOT NULL,
    PRIMARY KEY (pickup_hour, pickup_zone_id)
);
