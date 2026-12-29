# Replay source observations with later timestamps for isolated ingestion tests.
# Measurements and missing values stay unchanged; source CSV files are not edited.
# Use --dry-run to check generated records without sending Kafka messages.
import argparse
import logging
import math
import time
from datetime import date, datetime

from confluent_kafka import Producer

from consumer import prepare_observation
from producer import observation_time, ordered_rows, send_observation


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="/data")
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--topic", default="air-quality-scale-ingestion")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--limit", type=int, default=720)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    # Start synthetic observations after the prepared ten-year archive.
    try:
        start_date = date.fromisoformat(args.start_date)
    except ValueError:
        parser.error("Use a start date in YYYY-MM-DD format")

    if start_date < date(2023, 3, 1):
        parser.error("Start date must be 2023-03-01 or later")

    if not math.isfinite(args.interval) or args.interval < 0:
        parser.error("Interval must be finite and non-negative")
    if not 1 <= args.limit <= 420768:
        parser.error("Limit must be between 1 and 420768")

    # Prevent this test script from using the normal observation topic.
    if args.topic == "air-quality-observations":
        parser.error("Use a separate topic for synthetic ingestion")

    # Shift the first source date to the requested synthetic start date.
    # A fixed offset preserves the spacing between all source observations.
    start = datetime.combine(start_date, datetime.min.time())
    shift = start - datetime(2013, 3, 1)

    # Dry runs do not create a Kafka producer or send any messages.
    kafka_producer = None
    if not args.dry_run:
        kafka_producer = Producer({
            "bootstrap.servers": "kafka:9092",
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 60000,
        })

    logging.info(
        "Synthetic replay: start=%s limit=%s interval=%s dry_run=%s",
        start.isoformat(), args.limit, args.interval, args.dry_run,
    )

    processed = 0

    for original in ordered_rows(args.data_dir):
        # Change a copy, leaving the original CSV observation unchanged.
        row = original.copy()
        timestamp = observation_time(original) + shift

        # The consumer builds its timestamp from these four fields.
        row["year"] = str(timestamp.year)
        row["month"] = str(timestamp.month)
        row["day"] = str(timestamp.day)
        row["hour"] = str(timestamp.hour)

        # Check that the generated observation satisfies consumer validation.
        prepare_observation(row)

        if not args.dry_run:
            # Return only after Kafka confirms delivery.
            # Database completion must still be checked separately.
            send_observation(kafka_producer, args.topic, row)

        processed += 1

        # Show initial examples and periodic progress without excessive output.
        if processed <= 3 or processed % 60 == 0 or processed == args.limit:
            logging.info(
                "%s %s: station=%s observed_at=%s PM2.5=%s",
                "Validated" if args.dry_run else "Delivered",
                processed,
                row["station"],
                timestamp.isoformat(),
                row["PM2.5"],
            )

        if processed >= args.limit:
            break

        # Dry runs skip pauses because they only validate generated records.
        if not args.dry_run:
            time.sleep(args.interval)

    if processed != args.limit:
        raise RuntimeError("Source files ended before the requested limit")

    logging.info(
        "%s finished: %s observations",
        "Dry run" if args.dry_run else "Kafka replay",
        processed,
    )


if __name__ == "__main__":
    main()