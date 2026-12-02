-- Top pickup zones across all published months. Weight fares by observations.
SELECT z.borough, z.zone, h.pickup_zone_id,
       sum(h.trip_count) AS trips,
       sum(h.fare_count) AS fare_observations,
       round(sum(h.fare_sum_usd) / nullif(sum(h.fare_count), 0), 2) AS mean_fare_usd
FROM hourly_pickup_zone h
JOIN taxi_zones z ON z.location_id = h.pickup_zone_id
GROUP BY z.borough, z.zone, h.pickup_zone_id
ORDER BY trips DESC, h.pickup_zone_id
LIMIT 10;
