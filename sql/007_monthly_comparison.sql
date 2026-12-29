-- Compare monthly PM2.5 levels across all stations for 2014.
-- Use only complete days for averages, and show data completeness separately.
WITH daily_results AS (
    SELECT *
    FROM report_daily_pm25(
        DATE '2014-01-01',
        DATE '2014-12-31'
    )
)
SELECT
    station,
    DATE_TRUNC('month', observation_date)::date AS observation_month,

    -- The reporting function includes every expected station-day.
    COUNT(*) AS expected_days,
    COUNT(*) FILTER (
        WHERE coverage_status = 'complete'
    ) AS complete_days,
    COUNT(*) FILTER (
        WHERE coverage_status <> 'complete'
    ) AS excluded_days,

    -- Show valid hourly coverage across the entire month.
    ROUND(
        SUM(valid_pm25_hours) * 100.0 / (COUNT(*) * 24),
        1
    ) AS valid_hour_coverage_percent,

    -- Each included day contains 24 valid readings.
    -- No complete days means this average is NULL.
    ROUND(
        AVG(available_readings_avg_pm25) FILTER (
            WHERE coverage_status = 'complete'
        ),
        3
    ) AS avg_pm25_on_complete_days

FROM daily_results
GROUP BY station, DATE_TRUNC('month', observation_date)::date
ORDER BY observation_month, avg_pm25_on_complete_days DESC NULLS LAST,
         station;