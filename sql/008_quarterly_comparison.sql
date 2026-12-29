-- Compare quarterly PM2.5 levels across stations during 2014–2016.
-- Calculate averages from complete days and show excluded-day counts.
WITH daily_results AS (
    SELECT *
    FROM report_daily_pm25(
        DATE '2014-01-01',
        DATE '2016-12-31'
    )
)
SELECT
    station,
    DATE_TRUNC('quarter', observation_date)::date AS quarter_start,

    -- Include every expected day, even when observations are missing.
    COUNT(*) AS expected_days,
    COUNT(*) FILTER (
        WHERE coverage_status = 'complete'
    ) AS complete_days,
    COUNT(*) FILTER (
        WHERE coverage_status <> 'complete'
    ) AS excluded_days,

    -- Measure hourly coverage over the whole quarter.
    ROUND(
        SUM(valid_pm25_hours) * 100.0 / (COUNT(*) * 24),
        1
    ) AS valid_hour_coverage_percent,

    -- Average the reported daily values only for complete days.
    ROUND(
        AVG(available_readings_avg_pm25) FILTER (
            WHERE coverage_status = 'complete'
        ),
        3
    ) AS avg_pm25_on_complete_days

FROM daily_results
GROUP BY station, DATE_TRUNC('quarter', observation_date)::date
ORDER BY quarter_start, avg_pm25_on_complete_days DESC NULLS LAST,
         station;