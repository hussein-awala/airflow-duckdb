-- Use recorded time in the air. Local departure and arrival clocks can span time zones.
SELECT
    FL_DATE AS flight_date,
    DISTANCE AS distance,
    AIR_TIME AS air_minutes
FROM read_parquet('s3://duckdb/flights.parquet')
WHERE AIR_TIME > 0 AND DISTANCE IS NOT NULL
ORDER BY FL_DATE, DISTANCE, AIR_TIME
LIMIT 5;
