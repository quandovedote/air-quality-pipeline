# Compare the four analyst queries with independent CSV calculations.
# This script does not send Kafka messages or modify PostgreSQL data.
import csv
import os
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import psycopg

from check_full_reporting import source_summaries
from check_full_storage import expected_values


def rounded(value, precision):
    # Use the same decimal rounding as the SQL reports.
    return value.quantize(Decimal(precision), rounding=ROUND_HALF_UP)


def period_results(stations, daily, start, end, quarterly=False, quality=False):
    # Collect expected results for every station and calendar day.
    # Positions: days, complete days, received hours, valid hours, average sum.
    totals = {}
    day = start

    while day <= end:
        month = ((day.month - 1) // 3) * 3 + 1 if quarterly else day.month
        period = date(day.year, month, 1)

        for station in stations:
            group = totals.setdefault(
                (station, period), [0, 0, 0, 0, Decimal("0")]
            )

            # Missing source days still count as expected days.
            received, valid, average, _, status = daily.get(
                (station, day),
                (0, 0, None, Decimal("0"), "no_received_records"),
            )
            group[0] += 1
            group[2] += received
            group[3] += valid

            # Match the documented mean of rounded complete-day averages.
            if status == "complete":
                group[1] += 1
                group[4] += average

        day += timedelta(days=1)

    expected = {}
    for key, (days, complete, received, valid, average_sum) in totals.items():
        coverage = rounded(Decimal(valid) * 100 / (days * 24), "0.1")
        excluded = days - complete

        if quality:
            expected[key] = (
                days * 24,
                received,
                valid,
                days * 24 - received,
                received - valid,
                excluded,
                coverage,
            )
        else:
            average = (
                rounded(average_sum / complete, "0.001")
                if complete else None
            )
            expected[key] = (
                days, complete, excluded, coverage, average
            )

    return expected


def hourly_results():
    # Build expected hourly values directly from the original CSV files.
    # The conversion helper is independent of the consumer's storage code.
    selected = {"Aotizhongxin", "Dongsi", "Dingling"}
    start = datetime(2015, 12, 1)
    end = datetime(2015, 12, 8)
    expected = {}

    for path in sorted(Path("/data").glob("PRSA_Data_*.csv")):
        with path.open(encoding="utf-8-sig", newline="") as source:
            for row in csv.DictReader(source):
                if row["station"].strip() not in selected:
                    continue

                values = expected_values(row)
                station, timestamp = values[:2]

                if start <= timestamp < end:
                    # Select PM2.5, PM10, temperature, wind direction and speed.
                    key = (station, timestamp)
                    if key in expected:
                        raise RuntimeError(f"Duplicate source hour: {key}")
                    expected[key] = (
                        values[2], values[3], values[8],
                        values[12], values[13],
                    )

    if len(expected) != 504:
        raise RuntimeError("Expected 504 source hourly observations")

    return expected


def verify(connection, filename, expected, expected_count):
    # Execute the actual SQL file, rather than a copied version of its query.
    query = (Path("/sql") / filename).read_text(encoding="utf-8")
    rows = connection.execute(query).fetchall()

    # Each query's first two columns identify its station and period or hour.
    actual = {tuple(row[:2]): tuple(row[2:]) for row in rows}
    if len(rows) != len(actual):
        raise RuntimeError(f"{filename}: duplicate result keys")

    if len(expected) != expected_count:
        raise RuntimeError(f"{filename}: unexpected CSV result count")

    differences = [
        key for key in actual.keys() | expected.keys()
        if key not in actual or key not in expected
        or actual[key] != expected[key]
    ]

    if differences:
        key = sorted(differences)[0]
        raise RuntimeError(
            f"{filename}: {len(differences)} mismatches. "
            f"Example {key}: CSV={expected.get(key)}, "
            f"SQL={actual.get(key)}"
        )

    print(
        f"PASS: {filename}: {len(rows)} rows, zero mismatches",
        flush=True,
    )


def main():
    # Reuse the existing independent daily calculations from the CSV files.
    stations, daily = source_summaries()

    monthly = period_results(
        stations, daily, date(2014, 1, 1), date(2014, 12, 31)
    )
    quarterly = period_results(
        stations, daily, date(2014, 1, 1), date(2016, 12, 31),
        quarterly=True,
    )
    quality = period_results(
        stations, daily, date(2014, 1, 1), date(2016, 12, 31),
        quality=True,
    )
    hourly = hourly_results()

    # Use local Compose defaults unless environment settings override them.
    with psycopg.connect(
        host=os.getenv("PGHOST", "postgres"),
        dbname=os.getenv("PGDATABASE", "air_quality"),
        user=os.getenv("PGUSER", "air_quality"),
        password=os.getenv("PGPASSWORD", "local_dev_password"),
        connect_timeout=10,
    ) as connection:
        # Keep a consistent database snapshot and prevent database writes.
        connection.execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        )

        verify(connection, "007_monthly_comparison.sql", monthly, 144)
        verify(connection, "008_quarterly_comparison.sql", quarterly, 144)
        verify(connection, "009_hourly_investigation.sql", hourly, 504)
        verify(connection, "010_monthly_data_quality.sql", quality, 432)

    print("PASS: all four analyst queries match the source calculations.")


if __name__ == "__main__":
    main()