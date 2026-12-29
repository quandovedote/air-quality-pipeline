-- Identify monthly data gaps across all stations during 2014–2016.
-- Include every expected station-day, even when no records were received.
WITH daily_results AS (
    SELECT *
    FROM report_daily_pm25(
        DATE '2014-01-01',
        DATE '2016-12-31'
    )
)
SELECT
    station,
    DATE_TRUNC('month', observation_date)::date AS observation_month,
    COUNT(*) * 24 AS expected_hours,
    SUM(received_hours) AS received_hours,
    SUM(valid_pm25_hours) AS valid_pm25_hours,

    -- Separate absent records from received records with missing PM2.5.
    COUNT(*) * 24 - SUM(received_hours) AS unreceived_hours,
    SUM(received_hours) - SUM(valid_pm25_hours)
        AS received_hours_without_pm25,

    COUNT(*) FILTER (
        WHERE coverage_status <> 'complete'
    ) AS days_requiring_review,

    ROUND(
        SUM(valid_pm25_hours) * 100.0 / (COUNT(*) * 24),
        1
    ) AS valid_hour_coverage_percent

FROM daily_results
GROUP BY station, DATE_TRUNC('month', observation_date)::date

-- Show months with the lowest coverage first.
ORDER BY valid_hour_coverage_percent, observation_month, station;