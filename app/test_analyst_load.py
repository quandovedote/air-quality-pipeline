# Measure how quickly the analyst queries respond with simultaneous users.
# Each simulated user has a separate PostgreSQL connection.
# This script reads database data but does not insert, update or delete it.
# Measurements are saved as JSON files in the mounted /results folder.
import argparse
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from threading import Barrier

import psycopg


# Each pair contains a SQL filename and its expected number of result rows.
# These row counts were checked against the original CSV files.
REPORTS = [
    ("007_monthly_comparison.sql", 144),
    ("008_quarterly_comparison.sql", 144),
    ("009_hourly_investigation.sql", 504),
    ("010_monthly_data_quality.sql", 432),
]


def connect():
    # Use environment settings when provided, with local prototype defaults.
    # The hostname "postgres" works inside the Docker Compose network.
    #
    # autocommit=True lets each query finish its own transaction.
    # This avoids keeping a transaction open while the user is waiting.
    #
    # The connection settings prevent database writes and cancel SQL
    # statements that take longer than 30 seconds.
    return psycopg.connect(
        host=os.getenv("PGHOST", "postgres"),
        dbname=os.getenv("PGDATABASE", "air_quality"),
        user=os.getenv("PGUSER", "air_quality"),
        password=os.getenv("PGPASSWORD", "local_dev_password"),
        connect_timeout=10,
        autocommit=True,
        options=(
            "-c default_transaction_read_only=on "
            "-c statement_timeout=30000"
        ),
    )


def fetch_report(connection, query, expected_count):
    # Execute the SQL and retrieve every returned row.
    # This means response timing includes receiving the complete result.
    #
    # Disable prepared statements so repeated requests keep the same
    # execution method instead of switching to a saved prepared statement.
    with connection.cursor() as cursor:
        cursor.execute(query, prepare=False)
        rows = cursor.fetchall()

    # Check the result size during the load test.
    # Detailed value comparisons are handled by check_analyst_queries.py.
    if len(rows) != expected_count:
        raise RuntimeError(
            f"Expected {expected_count} rows; received {len(rows)}"
        )
    return len(rows)


def run_user(user, args, queries, barrier):
    # Keep this user's measured requests in a separate list.
    records = []

    try:
        # Keep one database connection open for this user's session.
        # Other simulated users create their own connections.
        with connect() as connection:
            # Run every report once without recording response times.
            # This warm-up allows PostgreSQL to load frequently used data.
            for step in range(len(queries)):
                # Different users start at different reports.
                # The % operator wraps the position back to the first report.
                _, query, count = queries[(user + step) % len(queries)]
                fetch_report(connection, query, count)

                # Simulate time spent reading a result before the next request.
                if step < len(queries) - 1:
                    time.sleep(args.think_seconds)

            # Wait until every user has completed warm-up.
            # The final arriving user triggers the shared measurement clock.
            # Stop waiting after 240 seconds if the group cannot become ready.
            barrier.wait(timeout=240)

            # One cycle means running each of the four reports once.
            requests = args.cycles * len(queries)
            for step in range(requests):
                filename, query, count = queries[
                    (user + step) % len(queries)
                ]

                # Use a clock designed for measuring elapsed time.
                started = time.perf_counter()
                status = "ok"
                error = None
                row_count = None

                try:
                    row_count = fetch_report(connection, query, count)
                except (psycopg.Error, RuntimeError) as problem:
                    # PostgreSQL uses SQLSTATE 57014 for query cancellation.
                    # In this test, it identifies statement-timeout failures.
                    # Other database or row-count failures are recorded as errors.
                    status = (
                        "timeout"
                        if getattr(problem, "sqlstate", None) == "57014"
                        else "error"
                    )
                    error = str(problem)

                # Record successful and failed requests.
                # Convert elapsed seconds into milliseconds.
                # The five-second user pause is not part of this response time.
                records.append({
                    "user": user + 1,
                    "request": step + 1,
                    "report": filename,
                    "response_ms": (
                        time.perf_counter() - started
                    ) * 1000,
                    "status": status,
                    "row_count": row_count,
                    "error": error,
                })

                # Wait before the next request, but not after the final one.
                if step < requests - 1:
                    time.sleep(args.think_seconds)

            # Record when this user finishes the measured workload.
            finished = time.perf_counter()

        # The connection closes when its "with" block finishes.
        return records, finished

    except Exception:
        # If connection setup or warm-up fails, release waiting users.
        # This prevents them waiting indefinitely for a missing participant.
        barrier.abort()
        raise


def summarize(records):
    # Build a separate performance summary for each report.
    summary = {}

    for filename, _ in REPORTS:
        selected = [
            row for row in records if row["report"] == filename
        ]

        # Calculate response-time statistics from successful requests only.
        # Errors and timeouts are counted separately rather than hidden.
        times = sorted(
            row["response_ms"] for row in selected
            if row["status"] == "ok"
        )

        # Median is the middle response time.
        # The 95th percentile is the value at the rounded-up 95% position.
        # With very few measurements, this percentile is not a robust estimate.
        summary[filename] = {
            "successful_queries": len(times),
            "errors": sum(row["status"] == "error" for row in selected),
            "timeouts": sum(
                row["status"] == "timeout" for row in selected
            ),
            "median_ms": median(times) if times else None,
            "p95_ms": (
                times[math.ceil(0.95 * len(times)) - 1]
                if times else None
            ),
        }

    return summary


def main():
    # Read test settings from command-line options.
    # Defaults: one user, five measured cycles, three repetitions,
    # and a five-second pause between requests.
    parser = argparse.ArgumentParser()
    parser.add_argument("--users", type=int, default=1)
    parser.add_argument("--cycles", type=int, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--think-seconds", type=float, default=5)
    parser.add_argument("--label", default="baseline")
    args = parser.parse_args()

    # Reject settings that cannot produce a meaningful test.
    if min(args.users, args.cycles, args.repeats) < 1:
        parser.error("Users, cycles and repeats must be at least 1")
    if not math.isfinite(args.think_seconds) or args.think_seconds < 0:
        parser.error("Think time must be finite and non-negative")

    # Keep the label suitable for use in the saved result filename.
    if not args.label.replace("-", "").replace("_", "").isalnum():
        parser.error("Use letters, numbers, hyphens or underscores in label")

    # Read the actual SQL files once, before timing any queries.
    # /sql is the project's SQL folder mounted into the container.
    queries = [
        (
            filename,
            (Path("/sql") / filename).read_text(encoding="utf-8"),
            count,
        )
        for filename, count in REPORTS
    ]

    # Record the archive size and PostgreSQL version before testing.
    # This preparation is excluded from query response times.
    with connect() as connection:
        observation_count = connection.execute(
            "SELECT COUNT(*) FROM observations"
        ).fetchone()[0]
        database_version = connection.execute(
            "SELECT version()"
        ).fetchone()[0]

    # Save results outside the temporary container through the mounted folder.
    output_directory = Path("/results")
    output_directory.mkdir(parents=True, exist_ok=True)

    # Remember whether any measured request fails across all repetitions.
    failed = False

    for repeat in range(1, args.repeats + 1):
        print(
            f"Repeat {repeat}/{args.repeats}: "
            f"warming up {args.users} user(s)",
            flush=True,
        )
        clock = []

        def begin_measurement():
            # Called once when all users reach the end of warm-up.
            # Store a shared start time for measuring overall throughput.
            clock.append(time.perf_counter())
            print("Warm-up complete; measuring queries", flush=True)

        # A barrier makes all users wait at the same point before measuring.
        barrier = Barrier(args.users, action=begin_measurement)

        # Run one worker thread per simulated analyst.
        # Separate database connections allow their queries to overlap.
        with ThreadPoolExecutor(max_workers=args.users) as executor:
            futures = [
                executor.submit(
                    run_user, user, args, queries, barrier
                )
                for user in range(args.users)
            ]

            # Wait for every worker and collect its results.
            # A setup or warm-up exception stops this repetition.
            completed = [future.result() for future in futures]

        # Combine individual users' request records into one list.
        records = [
            record
            for user_records, _ in completed
            for record in user_records
        ]

        # Measure from the shared start until the last user finishes.
        # This overall duration includes pauses between measured requests.
        # It excludes connection setup and warm-up.
        duration = max(end for _, end in completed) - clock[0]
        successful = sum(row["status"] == "ok" for row in records)
        summary = summarize(records)
        failed = failed or successful != len(records)

        # Keep settings, software versions, summaries and individual requests.
        # The UTC timestamp here is generated when assembling the result.
        result = {
            "started_utc": datetime.now(timezone.utc).isoformat(),
            "settings": vars(args),
            "repeat": repeat,
            "observations": observation_count,
            "database_version": database_version,
            "psycopg_version": psycopg.__version__,
            "measurement_seconds": duration,
            "successful_queries_per_second": successful / duration,
            "summary": summary,
            "requests": records,
        }

        # Give each repetition its own timestamped JSON file.
        # UTC avoids ambiguity caused by local time zones.
        timestamp = datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%S%fZ"
        )
        path = output_directory / (
            f"{args.label}_{args.users}users_{timestamp}.json"
        )
        path.write_text(
            json.dumps(result, indent=2), encoding="utf-8"
        )

        # Display progress and the location of the saved measurements.
        print(json.dumps(summary, indent=2), flush=True)
        print(
            f"Successful queries/second: {successful / duration:.3f}",
            flush=True,
        )
        print(f"Saved results: {path}", flush=True)

    # Preserve the result files but exit unsuccessfully if requests failed.
    # Response times above the five-second target do not trigger this exit.
    if failed:
        raise SystemExit("Some measured queries failed; inspect results.")


# Run main only when this file is executed directly.
if __name__ == "__main__":
    main()