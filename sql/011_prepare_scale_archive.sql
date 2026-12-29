-- Extend the separate test database to a ten-year archive.
-- Repeat source measurements at later timestamps, preserving NULL values.
-- Added observations are synthetic and must not be used as real later data.
BEGIN;

-- Stop before making changes if connected to the wrong database.
DO $$
BEGIN
    IF current_database() <> 'air_quality_scale' THEN
        RAISE EXCEPTION
            'Run this script only against air_quality_scale';
    END IF;

    -- Confirm that the complete original archive is available.
    IF (
        SELECT COUNT(*)
        FROM observations
        WHERE observed_at >= TIMESTAMP '2013-03-01'
          AND observed_at < TIMESTAMP '2017-03-01'
    ) <> 420768 THEN
        RAISE EXCEPTION 'Expected 420,768 original observations';
    END IF;
END;
$$;

-- Record which dates contain real source data and synthetic test data.
CREATE TABLE IF NOT EXISTS test_archive_metadata (
    archive_name TEXT PRIMARY KEY,
    original_start TIMESTAMP NOT NULL,
    original_end_exclusive TIMESTAMP NOT NULL,
    synthetic_start TIMESTAMP NOT NULL,
    synthetic_end_exclusive TIMESTAMP NOT NULL,
    repetition_days INTEGER NOT NULL,
    description TEXT NOT NULL
);

INSERT INTO test_archive_metadata
VALUES (
    'ten_year_archive',
    TIMESTAMP '2013-03-01',
    TIMESTAMP '2017-03-01',
    TIMESTAMP '2017-03-01',
    TIMESTAMP '2023-03-01',
    1461,
    'Synthetic extension for engineering tests only. Original values and '
    'missing readings repeat every 1461 days; timestamps are shifted. '
    'This is not a forecast or additional real monitoring data.'
)
ON CONFLICT (archive_name) DO NOTHING;

-- Copy the original four-year block twice using fixed day offsets.
-- The second copy is shortened at the ten-year archive boundary.
-- Always read from the original dates, never from earlier synthetic copies.
INSERT INTO observations (
    station, observed_at,
    pm25, pm10, so2, no2, co, o3,
    temperature, pressure, dew_point, rainfall,
    wind_direction, wind_speed
)
SELECT
    original.station,
    original.observed_at + copies.day_offset * INTERVAL '1 day',
    original.pm25,
    original.pm10,
    original.so2,
    original.no2,
    original.co,
    original.o3,
    original.temperature,
    original.pressure,
    original.dew_point,
    original.rainfall,
    original.wind_direction,
    original.wind_speed
FROM observations AS original
CROSS JOIN (VALUES (1461), (2922)) AS copies(day_offset)
WHERE original.observed_at >= TIMESTAMP '2013-03-01'
  AND original.observed_at < TIMESTAMP '2017-03-01'
  AND original.observed_at + copies.day_offset * INTERVAL '1 day'
      < TIMESTAMP '2023-03-01'

-- Allow the script to run again without inserting duplicate observations.
ON CONFLICT (station, observed_at) DO NOTHING;

-- Check the archive size and date boundaries before committing changes.
DO $$
BEGIN
    IF (
        SELECT COUNT(*) FROM observations
    ) <> 1051776 THEN
        RAISE EXCEPTION 'Expected 1,051,776 total observations';
    END IF;

    IF (
        SELECT COUNT(DISTINCT station) FROM observations
    ) <> 12 THEN
        RAISE EXCEPTION 'Expected 12 stations';
    END IF;

    IF EXISTS (
        SELECT station
        FROM observations
        GROUP BY station
        HAVING COUNT(*) <> 87648
           OR MIN(observed_at) <> TIMESTAMP '2013-03-01 00:00:00'
           OR MAX(observed_at) <> TIMESTAMP '2023-02-28 23:00:00'
    ) THEN
        RAISE EXCEPTION 'Unexpected station counts or date boundaries';
    END IF;
END;
$$;

COMMIT;

-- Refresh the statistics PostgreSQL uses when choosing query plans.
ANALYZE observations;

-- Display the final archive composition.
SELECT
    COUNT(*) AS total_observations,
    COUNT(*) FILTER (
        WHERE observed_at < TIMESTAMP '2017-03-01'
    ) AS original_observations,
    COUNT(*) FILTER (
        WHERE observed_at >= TIMESTAMP '2017-03-01'
    ) AS synthetic_observations,
    MIN(observed_at) AS first_observation,
    MAX(observed_at) AS last_observation
FROM observations;