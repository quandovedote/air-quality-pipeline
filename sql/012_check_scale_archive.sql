-- Check every synthetic observation against its original source record.
-- This script reads data without modifying the database.
BEGIN TRANSACTION READ ONLY;

DO $$
DECLARE
    checked_rows BIGINT;
    missing_sources BIGINT;
    mismatches BIGINT;
BEGIN
    IF current_database() <> 'air_quality_scale' THEN
        RAISE EXCEPTION
            'Run this script only against air_quality_scale';
    END IF;

    -- Map each synthetic timestamp back into the original four-year block.
    -- Modulo wraps elapsed seconds around the 1461-day source period.
    WITH mapped AS (
        SELECT
            synthetic.*,
            TIMESTAMP '2013-03-01'
            + (
                EXTRACT(
                    EPOCH FROM (
                        synthetic.observed_at - TIMESTAMP '2013-03-01'
                    )
                )::bigint % (1461::bigint * 86400)
            ) * INTERVAL '1 second' AS source_timestamp
        FROM observations AS synthetic
        WHERE synthetic.observed_at >= TIMESTAMP '2017-03-01'
          AND synthetic.observed_at < TIMESTAMP '2023-03-01'
    )
    SELECT
        COUNT(*),
        COUNT(*) FILTER (
            WHERE original.station IS NULL
        ),
        COUNT(*) FILTER (
            WHERE ROW(
                mapped.pm25, mapped.pm10,
                mapped.so2, mapped.no2, mapped.co, mapped.o3,
                mapped.temperature, mapped.pressure,
                mapped.dew_point, mapped.rainfall,
                mapped.wind_direction, mapped.wind_speed
            ) IS DISTINCT FROM ROW(
                original.pm25, original.pm10,
                original.so2, original.no2, original.co, original.o3,
                original.temperature, original.pressure,
                original.dew_point, original.rainfall,
                original.wind_direction, original.wind_speed
            )
        )
    INTO checked_rows, missing_sources, mismatches
    FROM mapped
    LEFT JOIN observations AS original
        ON original.station = mapped.station
       AND original.observed_at = mapped.source_timestamp;

    -- IS DISTINCT FROM detects differences even when values contain NULL.
    IF checked_rows <> 631008
       OR missing_sources <> 0
       OR mismatches <> 0 THEN
        RAISE EXCEPTION
            'FAIL: checked=%, missing sources=%, mismatches=%',
            checked_rows, missing_sources, mismatches;
    END IF;

    RAISE NOTICE
        'PASS: % synthetic observations checked; zero missing sources and zero measurement mismatches',
        checked_rows;
END;
$$;

COMMIT;