# Air-Quality Streaming Pipeline

IU Project: Data Engineering (DLBDSEDE02)

## Purpose and usage

This prototype simulates a municipal sensor network delivering hourly
air-quality observations from 12 stations.

Environmental analysts can:
- Compare daily station averages and inspect excluded station-days.
- Compare monthly PM2.5 levels across stations over a year.
- Review quarterly patterns across three years.
- Investigate hourly pollution and weather readings at selected stations.
- Identify months and stations with missing PM2.5 readings.
- Review monthly patterns across the ten-year synthetic test archive.

Daily reports show received-record counts, valid-reading counts and
coverage against 24 expected hourly measurements.

The example daily comparison includes only days with 24 valid PM2.5
readings. Monthly and quarterly comparison queries average the reported
daily averages from complete days and show excluded-day counts separately.
Stations may have different included days, which limits direct comparisons.

Municipal planners could use reviewed results to prioritise further
environmental investigation. A user-facing dashboard is outside the scope
of this prototype.

The completeness rule is a conservative prototype choice, not an official
air-quality reporting standard. Complete coverage does not establish
sensor accuracy or eliminate sampling bias.

## Architecture

CSV files → Python producer → Kafka → Python consumer → PostgreSQL

- Producer: replays observations in timestamp order at configurable intervals.
- Kafka: retains messages independently of database availability.
- Consumer: validates records, converts missing values and writes to PostgreSQL.
- PostgreSQL: stores observations and calculates reports on demand.
- Docker Compose: coordinates application services and initialization.

The prototype uses one Kafka broker with replication factor 1.

## Requirements

- Docker Desktop, or Docker Engine with Docker Compose
- Git
- The 12 dataset CSV files described below

Python and its dependencies run inside Docker.

## Get the project

Clone the repository and enter its folder:

```bash
git clone https://github.com/quandovedote/air-quality-pipeline.git
cd air-quality-pipeline
```

Then download the dataset as described below.

## Dataset setup

Download and extract the Beijing Multi-Site Air Quality dataset:

https://www.kaggle.com/datasets/sid321axn/beijing-multisite-airquality-data-set

Original dataset and citation:

Chen, S. (2017). Beijing Multi-Site Air Quality [Dataset].
UCI Machine Learning Repository.
https://doi.org/10.24432/C5RK5G

The original repository lists the dataset under CC BY 4.0.

Create a folder named `data` in the project root. Place all 12 original
`PRSA_Data_*.csv` files directly inside it, without an enclosing subfolder.

The dataset contains 420,768 hourly station observations from
1 March 2013 to 28 February 2017. Source files are not included in Git.

## Start the pipeline

From the project root:

```bash
docker compose up -d --build
```

On fresh storage, this automatically:

1. Creates the database table, station registry, view and reporting function.
2. Starts Kafka and creates `air-quality-observations`.
3. Starts the continuous database consumer.
4. Replays a default sample of 24 observations.

Inspect services and logs:

```bash
docker compose ps -a
docker compose logs --tail 30 producer consumer
```

The setup service and sample producer should exit with code 0.
Kafka, PostgreSQL and the consumer remain running.

Check stored observations:

```bash
docker compose exec postgres psql -U air_quality -d air_quality -P pager=off -c "SELECT COUNT(*) FROM observations;"
```

A fresh default run should eventually contain 24 rows.
These 24 observations cover two hours across 12 stations, not a full day.
Daily reports will therefore show incomplete coverage until more
observations are replayed.

## Replay a larger sample

Replay the first five days across all 12 stations:

```bash
docker compose run --rm producer python producer.py --limit 1440 --interval 0
```

`--limit` controls the total number of observations across all stations.
`--interval` controls the delay in seconds between messages.

Each replay starts from the beginning of the files. Existing station-hour
records are ignored by the consumer, preventing duplicate database rows.

## Query daily results

```bash
docker compose exec postgres psql -U air_quality -d air_quality -P pager=off -c "SELECT * FROM report_daily_pm25(DATE '2013-03-04', DATE '2013-03-05') ORDER BY observation_date, station;"
```

Both dates are included. Load the five-day sample first to populate this period.

Run the example comparison and excluded-results queries:

```bash
docker compose exec -T postgres psql -U air_quality -d air_quality -P pager=off -v ON_ERROR_STOP=1 < sql/003_station_comparison.sql
```

PM2.5 averages are in µg/m³. SQL NULL means unavailable, not zero.
In psql output, NULL is normally displayed as a blank cell.

Report statuses:

- `complete`: 24 valid PM2.5 readings.
- `incomplete`: 1–23 valid PM2.5 readings.
- `no_valid_measurements`: records exist, but all PM2.5 values are missing.
- `no_received_records`: no records exist for the expected station-day.

Reports assume all 12 registered stations are active throughout the
requested period. They describe currently stored data and do not declare
an incomplete day permanently final.

## Correctness and recovery

- Observation timestamps represent Beijing local time.
- Ingestion timestamps are recorded separately.
- The station–timestamp primary key prevents duplicate rows.
- Missing CSV measurements become SQL NULL.
- Invalid station names, dates and selected invalid measurements stop processing.
- Kafka progress is committed only after a successful database transaction.
- Database connection failures trigger up to five connection attempts,
  with a two-second wait between failed attempts.
- Docker restarts the consumer if it exits with an error.
- The producer waits and retries when the expected source files cannot
  be found or opened before replay.
- Named volumes preserve Kafka and PostgreSQL data across container recreation.

A persistent invalid message blocks consumer progress and requires investigation.
Recovery from source read errors during replay has not been implemented.
The single broker provides no replicated protection against storage loss.
Kafka buffering is limited by retention settings and available disk space.
Named volumes are not backups and do not prevent file corruption.
Recovery from damaged Kafka storage may require manual intervention.

Database credentials in Compose are local prototype credentials.

## Verification performed

- End-to-end streaming and storage.
- Sample field values and NA-to-NULL conversion.
- Duplicate replay without additional database rows.
- Recovery following a database outage and manual consumer restart.
- Automatic consumer recovery following a database outage.
- Source availability recovery before replay, without restarting the producer.
- Daily averages, incomplete coverage and absent station-days.
- Reports updating when additional historical observations arrive.
- Fresh database, Kafka and complete local startup.
- Validation of all 420,768 source rows: no failures under current rules.
- Query-plan checks against the 420,768-row database: indexed
  station-and-day lookup and date filtering before daily aggregation.
  Single local execution times were approximately 8 ms for the lookup
  and 91 ms for the five-day report; these are not production benchmarks.
- Reporting with 24 received records but no valid PM2.5 measurements,
  verified using a rolled-back transaction.
- Kafka topic end offset and committed consumer offset preserved across
  broker container recreation with its named volume retained.
- Additional read-only tests with 1, 5, 10 and 20 concurrent
  users against the completed ten-year archive. All 2,160
  measured queries completed without errors or timeouts.
- Linear extrapolation estimated a mean response time of
  approximately 0.849 seconds at 100 users (R² = 0.884).
  This is an exploratory estimate, not verified performance.

The response-time graph and methodology are documented in
[WORKLOAD.md](WORKLOAD.md). Instructions for reproducing the
analysis are provided in [TESTING.md](TESTING.md).

On 11 November 2026, Kafka failed to start because its
replication-offset-checkpoint file contained invalid data. Kafka storage
was backed up and the archive's readability checked before the damaged
checkpoint was renamed. Kafka then recreated the checkpoint and started
successfully. The original cause of the damage remains unknown.

After recovery, 24 observations were replayed and recognised as duplicates.
PostgreSQL retained its 1,440 observations, and the consumer reached zero
lag at offset 3038. Old topic messages and the previous consumer-group
bookmark were unavailable; retention expiry was a possible explanation
but was not conclusively established. This was manual recovery, not an
automatic repair performed by the pipeline.

A clean local Git clone and a fresh clone from the public GitHub repository
were tested successfully on the development Mac using fresh Docker volumes
and manually supplied dataset files. The GitHub clone test automatically
created the database and Kafka topic, stored 24 observations across 12
stations, and returned reports showing two received hours per station
with incomplete coverage.

Full-dataset ingestion was verified using the separate GitHub test setup.
PostgreSQL stored all 420,768 unique observations across 12 stations,
with 35,064 observations per station, and the Kafka consumer reached
zero lag.

An independent comparison against the source CSV files found zero
mismatches in station names, observation timestamps and all 12 measurement
fields, including missing values. The comparison confirmed that all
8,739 missing PM2.5 readings were preserved as SQL NULL.

Independent CSV calculations matched all 17,532 station-days returned by
the daily summary view, including daily averages, received-record counts,
valid-reading counts, coverage percentages and statuses. Results comprised
15,144 complete station-days, 2,323 incomplete station-days and 65 with
no valid PM2.5 measurements.

The reporting function matched the same results and correctly returned
24 additional no_received_records rows when the requested period included
one day before and one day after the dataset.

Further tests covered 1, 5, 10 and 20 simulated concurrent analysts using
a mixed reporting workload, with five-second pauses between requests.

A separate database was extended to a ten-year archive containing
1,051,776 observations. Its 631,008 synthetic records preserved the
original measurements and missing values under later timestamps.
Checks found zero measurement mismatches, and source-based calculations
matched all 1,440 rows in the ten-year monthly report.

The archive-wide workload was tested with 20 users while Kafka delivered
new observations. All 1,200 measured queries completed without errors or
timeouts. The highest per-repetition p95 response time was 2.188 seconds,
below the provisional five-second project target.

All 720 newly streamed observations were subsequently verified against
their source measurements and expected timestamps. Kafka lag reached zero.

Detailed methods, results and the conditional projection for 100 users
are documented in [WORKLOAD.md](WORKLOAD.md). Raw measurements and
ingestion evidence are stored in [results](results/).

Performance at 100 users, production deployment and execution on another
machine remain untested. Synthetic data is used for engineering tests,
not environmental conclusions.

Run validation checks:

```bash
docker compose run --no-deps --build --rm producer python check_validation.py
docker compose run --no-deps --rm producer python check_dataset.py
```

Check database connectivity and the stored row count:

```bash
docker compose up -d postgres
docker compose run --no-deps --build --rm producer python check_database.py
```

Test reporting when all 24 received PM2.5 readings are missing:

```bash
docker compose exec -T postgres psql -U air_quality -d air_quality -P pager=off -v ON_ERROR_STOP=1 < sql/006_missing_pm25_test.sql
```

The reporting test inserts artificial observations inside a transaction
and rolls them back afterwards.

Inspect query plans:

```bash
docker compose exec -T postgres psql -U air_quality -d air_quality -P pager=off -v ON_ERROR_STOP=1 < sql/005_query_performance.sql
```

## Full-dataset verification

These optional read-only checks require the 12 original CSV files and
all 420,768 observations stored in PostgreSQL. They will fail against
the default 24-observation sample.

If the full dataset has not already been loaded, run the following command
with the pipeline running. Otherwise, proceed to the completion checks:

```bash
docker compose run --rm producer python producer.py --limit 420768 --interval 0
```

Producer completion confirms Kafka delivery, not database completion.
The consumer may continue processing a backlog after the producer exits.
Full-dataset storage took substantially longer than Kafka delivery in
the local test; processing time depends on the machine and configuration.

Wait until PostgreSQL contains 420,768 observations and the consumer
group air-quality-storage reports zero lag:

```bash
docker compose exec postgres psql -U air_quality -d air_quality -P pager=off -c "SELECT COUNT(*) FROM observations;"
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group air-quality-storage --describe
```

Then run the verification scripts:

```bash
docker compose run --no-deps --build --rm producer python check_full_storage.py
docker compose run --no-deps --rm producer python check_full_reporting.py
```

The storage check compares every station, observation timestamp and
measurement field with the source CSV files, including missing values.
The reporting check independently calculates daily PM2.5 results from
the CSV files and compares them with the SQL view and reporting function.
It also checks absent station-days immediately outside the dataset.

Both scripts raise an error if a comparison fails.

The commands above use the default Compose project. If using a separate
test project, add its project option to every command, for example:
docker compose -p air-quality-github-test ...

## Extended analyst queries

These examples require the complete original dataset for the stated
reporting periods. Run them from the project root.

| SQL file | Analyst task |
|---|---|
| `007_monthly_comparison.sql` | Monthly comparisons across all stations in 2014 |
| `008_quarterly_comparison.sql` | Quarterly comparisons during 2014–2016 |
| `009_hourly_investigation.sql` | One week of hourly readings at three stations |
| `010_monthly_data_quality.sql` | Monthly missing-data review during 2014–2016 |

For example, run the monthly comparison:

```bash
docker compose exec -T postgres psql -U air_quality -d air_quality -P pager=off -v ON_ERROR_STOP=1 < sql/007_monthly_comparison.sql
```

Use the other filenames in the same command to run the remaining reports.

Verify all four queries against calculations from the original CSV files:

```bash
docker compose run --no-deps --build --rm -v "$PWD/sql:/sql:ro" producer python check_analyst_queries.py
```

The additional `013_archive_monthly_comparison.sql` report covers
March 2013–February 2023 and is intended for the separate synthetic
scale-test database, not the original four-year database.

When using the existing test project, add
`-p air-quality-github-test` immediately after `docker compose`.

For scale-archive setup, load-test commands and concurrent-ingestion
verification, see [TESTING.md](TESTING.md).

## Stop the pipeline

```bash
docker compose down
```

This removes the project containers and network while retaining named volumes.
Do not add `--volumes` unless you intend to delete the stored project data.

Initialization SQL scripts run only on an empty database volume.
Editing those files does not automatically update an existing database.
