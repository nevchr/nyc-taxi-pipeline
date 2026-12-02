CREATE TEMP TABLE staged_hourly AS
WITH accepted AS (
    SELECT *,
        dropoff = pickup OR dropoff > pickup + INTERVAL '24 hours' AS unusual_duration,
        pickup_zone_id IN (264, 265) OR dropoff_zone_id IN (264, 265) AS special_zone,
        coalesce(fare < 0, false) OR coalesce(total < 0, false) AS negative_amount,
        fare IS NULL OR total IS NULL AS missing_amount
    FROM classified
    WHERE reason IS NULL
)
SELECT
    $month AS source_month,
    date_trunc('hour', pickup) AS pickup_hour,
    pickup_zone_id,
    count(*) AS trip_count,
    count(fare) AS fare_count,
    sum(fare) AS fare_sum_usd,
    count(total) AS total_count,
    sum(total) AS total_sum_usd,
    countif(unusual_duration OR special_zone OR negative_amount OR missing_amount) AS flagged_count,
    countif(unusual_duration) AS unusual_duration_count,
    countif(special_zone) AS special_zone_count,
    countif(negative_amount) AS negative_amount_count,
    countif(missing_amount) AS missing_amount_count
FROM accepted
GROUP BY pickup_hour, pickup_zone_id;
