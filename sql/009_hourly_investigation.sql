-- Inspect one week of hourly measurements at three selected stations.
-- Keep missing measurements visible as NULL rather than excluding them.
SELECT
    station,
    observed_at,
    pm25,
    pm10,
    temperature,
    wind_direction,
    wind_speed
FROM observations
WHERE station IN ('Aotizhongxin', 'Dongsi', 'Dingling')
  AND observed_at >= TIMESTAMP '2015-12-01 00:00:00'
  AND observed_at < TIMESTAMP '2015-12-08 00:00:00'
ORDER BY observed_at, station;