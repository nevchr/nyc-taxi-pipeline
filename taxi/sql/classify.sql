CREATE TEMP TABLE classified AS
WITH trips AS (
    SELECT
        file_row_number AS source_row,
        tpep_pickup_datetime AS pickup,
        tpep_dropoff_datetime AS dropoff,
        PULocationID AS pickup_zone_id,
        DOLocationID AS dropoff_zone_id,
        try_cast(fare_amount AS DECIMAL(18,2)) AS fare,
        try_cast(total_amount AS DECIMAL(18,2)) AS total
    FROM read_parquet($source, file_row_number = true)
)
SELECT t.*,
    CASE
        WHEN pickup IS NULL OR NOT isfinite(pickup) THEN 'invalid_pickup'
        WHEN pickup < $start_date OR pickup >= $end_date THEN 'pickup_outside_month'
        WHEN dropoff IS NULL OR NOT isfinite(dropoff) THEN 'invalid_dropoff'
        WHEN dropoff < pickup THEN 'dropoff_before_pickup'
        WHEN pu.location_id IS NULL THEN 'unmatched_pickup_zone'
        WHEN dz.location_id IS NULL THEN 'unmatched_dropoff_zone'
    END AS reason
FROM trips t
LEFT JOIN staged_zones pu ON pu.location_id = t.pickup_zone_id
LEFT JOIN staged_zones dz ON dz.location_id = t.dropoff_zone_id;
