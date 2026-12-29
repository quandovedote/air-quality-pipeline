# Compare the 720 newly streamed observations with the original CSV values.
# Expected timestamps are shifted to March 2023.
# This script reads PostgreSQL data without modifying it.
import csv
import os
from datetime import datetime
from pathlib import Path

import psycopg

from check_full_storage import FIELDS, expected_values


def main():
    source_start = datetime(2013, 3, 1)
    source_end = datetime(2013, 3, 3, 12)
    target_start = datetime(2023, 3, 1)
    shift = target_start - source_start
    expected = {}

    paths = sorted(Path("/data").glob("PRSA_Data_*.csv"))
    if len(paths) != 12:
        raise RuntimeError("Expected 12 source CSV files")

    # Read the first 60 hours for each station: 12 × 60 = 720 observations.
    # Build expected values independently of the producer and consumer.
    for path in paths:
        with path.open(encoding="utf-8-sig", newline="") as source:
            for row in csv.DictReader(source):
                values = expected_values(row)
                station, timestamp = values[:2]

                # Original station files are ordered by observation time.
                if timestamp >= source_end:
                    break
                if timestamp < source_start:
                    continue

                key = (station, timestamp + shift)
                if key in expected:
                    raise RuntimeError(f"Duplicate source key: {key}")
                expected[key] = values[2:]

    if len(expected) != 720:
        raise RuntimeError(f"Expected 720 source rows; found {len(expected)}")

    # Select measurements in the same order as the independent CSV conversion.
    columns = "station, observed_at, " + ", ".join(
        database for _, database in FIELDS
    )

    with psycopg.connect(
        host=os.getenv("PGHOST", "postgres"),
        dbname=os.getenv("PGDATABASE", "air_quality_scale"),
        user=os.getenv("PGUSER", "air_quality"),
        password=os.getenv("PGPASSWORD", "local_dev_password"),
        connect_timeout=10,
    ) as connection:
        connection.execute("SET TRANSACTION READ ONLY")

        database = connection.execute(
            "SELECT current_database()"
        ).fetchone()[0]
        if database != "air_quality_scale":
            raise RuntimeError("Run this check against air_quality_scale")

        # Include every row after the archive boundary to detect extra records.
        rows = connection.execute(
            f"SELECT {columns} FROM observations WHERE observed_at >= %s",
            (target_start,),
        ).fetchall()

    actual = {tuple(row[:2]): tuple(row[2:]) for row in rows}
    if len(actual) != len(rows):
        raise RuntimeError("Duplicate database result keys")

    # Detect missing or additional observations and any changed measurements.
    differences = [
        key for key in actual.keys() | expected.keys()
        if key not in actual or key not in expected
        or actual[key] != expected[key]
    ]

    if differences:
        key = sorted(differences)[0]
        raise RuntimeError(
            f"{len(differences)} mismatches. Example {key}: "
            f"CSV={expected.get(key)}, SQL={actual.get(key)}"
        )

    print(
        "PASS: all 720 streamed observations match expected timestamps "
        "and all 12 source measurement fields, including missing values."
    )


if __name__ == "__main__":
    main()