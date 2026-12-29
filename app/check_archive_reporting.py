# Check the ten-year monthly report against expected source-based results.
# Synthetic dates repeat the original four-year block every 1461 days.
# This script does not insert, update or delete database data.
import os
from datetime import date, timedelta

import psycopg

from check_full_reporting import source_summaries
from check_analyst_queries import period_results, verify


def main():
    # Calculate original daily results directly from the source CSV files.
    stations, original_daily = source_summaries()

    start = date(2013, 3, 1)
    end_exclusive = date(2023, 3, 1)
    archive_daily = {}

    # Build expected daily results for the complete ten-year period.
    for offset in range((end_exclusive - start).days):
        archive_day = start + timedelta(days=offset)

        # Wrap back to the beginning after each original four-year block.
        # This matches the documented synthetic archive generation rule.
        source_day = start + timedelta(days=offset % 1461)

        for station in stations:
            archive_daily[(station, archive_day)] = original_daily[
                (station, source_day)
            ]

    # Calculate monthly counts, coverage and complete-day averages in Python.
    # This helper does not use the SQL reporting function.
    expected = period_results(
        stations,
        archive_daily,
        start,
        end_exclusive - timedelta(days=1),
    )

    # Default to the separate scale database for this verification.
    with psycopg.connect(
        host=os.getenv("PGHOST", "postgres"),
        dbname=os.getenv("PGDATABASE", "air_quality_scale"),
        user=os.getenv("PGUSER", "air_quality"),
        password=os.getenv("PGPASSWORD", "local_dev_password"),
        connect_timeout=10,
    ) as connection:
        # Keep a consistent database snapshot and prevent database writes.
        connection.execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        )

        database = connection.execute(
            "SELECT current_database()"
        ).fetchone()[0]
        if database != "air_quality_scale":
            raise RuntimeError("Run this check against air_quality_scale")

        # Execute the actual SQL file and compare every returned value.
        # Expect 12 stations multiplied by 120 months.
        verify(
            connection,
            "013_archive_monthly_comparison.sql",
            expected,
            1440,
        )

    print("PASS: ten-year monthly results match source-based calculations.")


if __name__ == "__main__":
    main()