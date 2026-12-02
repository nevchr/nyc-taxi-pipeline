-- Manhattan pickups by local clock hour across all published dates.
SELECT hour(h.pickup_hour) AS local_hour,
       sum(h.trip_count) AS trips,
       sum(h.total_sum_usd) AS passenger_total_usd,
       round(sum(h.total_sum_usd) / nullif(sum(h.total_count), 0), 2) AS mean_total_usd,
       sum(h.flagged_count) AS flagged_trips
FROM hourly_pickup_zone h
JOIN taxi_zones z ON z.location_id = h.pickup_zone_id
WHERE z.borough = 'Manhattan'
GROUP BY local_hour
ORDER BY local_hour;
