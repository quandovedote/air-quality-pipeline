-- Review monthly station patterns across the entire ten-year test archive.
-- Dates from March 2017 onward contain synthetic engineering test data.
WITH daily_results AS (
    SELECT *
    FROM report_daily_pm25(
        DATE '2013-03-01',
        DATE '2023-02-28'
    )
)
SELECT
    station,
    DATE_TRUNC('month', observation_date)::date AS observation_month,

    -- Show how many days support each reported average.
    COUNT(*) AS expected_days,
    COUNT(*) FILTER (
        WHERE coverage_status = 'complete'
    ) AS complete_days,
    COUNT(*) FILTER (
        WHERE coverage_status <> 'complete'
    ) AS excluded_days,

    -- Calculate coverage across all expected hours in the month.
    ROUND(
        SUM(valid_pm25_hours) * 100.0 / (COUNT(*) * 24),
        1
    ) AS valid_hour_coverage_percent,

    -- Average reported daily values only when all 24 readings are valid.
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