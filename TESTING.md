# Scale and concurrency test procedure

See [WORKLOAD.md](WORKLOAD.md) for the scenario, measurement method,
results and limitations.

These are optional extended tests. They are not required for the default
24-observation demonstration.

The commands below use the Compose project air-quality-github-test.
If using another project, replace that project name consistently.

## Prerequisites

- Run commands from the repository root.
- Supply all 12 original CSV files in data/.
- Complete the README full-dataset ingestion and verification steps
  using this same Compose project.
- The original air_quality database must contain 420,768 observations.
- Docker must be running.

The procedure below describes an initial run. Our completed test database,
Kafka topic and results already exist. Do not repeat the ingestion
commands against that completed setup expecting another 720 new rows:
the primary key would reject duplicate station–timestamp pairs.

Keep the machine awake and avoid heavy background work during timing tests.
Results will vary with the machine and Docker resource allocation.

Create the result directory and start PostgreSQL:

```bash
mkdir -p results
docker compose -p air-quality-github-test up -d --wait postgres
```

## Verify the analyst queries

```bash
docker compose -p air-quality-github-test run --no-deps --build --rm -v "$PWD/sql:/sql:ro" producer python check_analyst_queries.py
```

Expected result counts are 144 monthly rows, 144 quarterly rows,
504 hourly rows and 432 data-quality rows, with zero mismatches.

## Original-archive concurrency baseline

For the recorded read-only baselines, PostgreSQL was running without
the Kafka producer and consumer. Stop those services if necessary:

```bash
docker compose -p air-quality-github-test stop producer consumer kafka
```

Run each user count sequentially:

```bash
for users in 1 5 10 20; do
  docker compose -p air-quality-github-test run --no-deps --rm -v "$PWD/sql:/sql:ro" -v "$PWD/results:/results" producer python test_analyst_load.py --users "$users" --cycles 5 --repeats 3 --label baseline
done
```

Each repetition warms up all four reports per user, then measures five
cycles. Each session waits five seconds between requests.

JSON files contain individual request timings, errors, timeouts,
result counts and summaries. Query latency includes fetching results;
overall throughput also includes user pauses.

The JSON field started_utc in the recorded files was generated when
assembling the result after measurement. It should not be interpreted
as the measurement start time.

## Prepare the ten-year archive

Stop the normal consumer before cloning so that no application connection
holds the source database open:

```bash
docker compose -p air-quality-github-test stop consumer
```

Create the separate database once:

```bash
docker compose -p air-quality-github-test exec postgres createdb -U air_quality --template=air_quality air_quality_scale
```

If air_quality_scale already exists from a completed preparation, skip
database creation rather than deleting it.

Prepare and verify the archive:

```bash
docker compose -p air-quality-github-test exec -T postgres psql -U air_quality -d air_quality_scale -P pager=off -v ON_ERROR_STOP=1 < sql/011_prepare_scale_archive.sql
docker compose -p air-quality-github-test exec -T postgres psql -U air_quality -d air_quality_scale -P pager=off -v ON_ERROR_STOP=1 < sql/012_check_scale_archive.sql
docker compose -p air-quality-github-test run --no-deps --build --rm -e PGDATABASE=air_quality_scale -v "$PWD/sql:/sql:ro" producer python check_archive_reporting.py
```

Expected archive size: 1,051,776 observations covering
March 2013–February 2023.

The SQL preparation loads synthetic records directly; it is not a Kafka
throughput test. Synthetic measurements repeat every 1461 days.

The preparation script expects the ten-year total before the additional
ingestion test. Once the extra 720 records exist, rerunning preparation
will fail its total-count check and roll back.

## Test archive growth with unchanged reporting windows

Run the original query mix against the larger database:

```bash
for users in 1 20; do
  docker compose -p air-quality-github-test run --no-deps --rm -e PGDATABASE=air_quality_scale -v "$PWD/sql:/sql:ro" -v "$PWD/results:/results" producer python test_analyst_load.py --users "$users" --cycles 5 --repeats 3 --label scale_archive
done
```

These tests retain the original date windows to assess the effect of
a larger stored archive.

## Test a report spanning all ten years

The archive load script replaces the one-year monthly report with
013_archive_monthly_comparison.sql. The other three reports stay unchanged.

```bash
for users in 1 20; do
  docker compose -p air-quality-github-test run --no-deps --rm -e PGDATABASE=air_quality_scale -v "$PWD/sql:/sql:ro" -v "$PWD/results:/results" producer python test_archive_load.py --users "$users" --cycles 5 --repeats 3 --label archive_wide
done
```

## Test reads during Kafka ingestion

This section requires a prepared scale database with no observations
dated March 2023 or later, and a fresh isolated topic and consumer group.

Check generated observations without sending messages:

```bash
docker compose -p air-quality-github-test run --no-deps --build --rm producer python producer_scale.py --start-date 2023-03-01 --limit 24 --dry-run
```

Start Kafka and create the isolated topic:

```bash
docker compose -p air-quality-github-test up -d --wait kafka
docker compose -p air-quality-github-test exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic air-quality-scale-ingestion --partitions 1 --replication-factor 1
```

Start the isolated consumer:

```bash
docker compose -p air-quality-github-test run -d --no-deps --name air-quality-scale-consumer -e PGDATABASE=air_quality_scale -e KAFKA_TOPIC=air-quality-scale-ingestion -e KAFKA_GROUP_ID=air-quality-scale-storage consumer python consumer.py --limit 720
```

The environment settings select the scale database, test topic and test
consumer group. Normal consumer defaults remain unchanged.

Capture the starting counts:

```bash
docker compose -p air-quality-github-test exec -T postgres psql -U air_quality -d air_quality_scale -P pager=off -c "SELECT clock_timestamp() AS checked_at, COUNT(*) AS total_observations, COUNT(*) FILTER (WHERE observed_at >= TIMESTAMP '2023-03-01') AS new_observations FROM observations;" | tee results/concurrent_ingestion_before.txt
```

Confirm 1,051,776 total observations and zero new observations before
continuing.

Start the producer, then immediately run the load test:

```bash
docker compose -p air-quality-github-test run -d --no-deps --name air-quality-scale-producer producer python producer_scale.py --start-date 2023-03-01 --limit 720 --interval 1
docker compose -p air-quality-github-test run --no-deps --rm -e PGDATABASE=air_quality_scale -v "$PWD/sql:/sql:ro" -v "$PWD/results:/results" producer python test_archive_load.py --users 20 --cycles 5 --repeats 3 --label concurrent_ingestion
```

After the load test returns, capture the database state:

```bash
docker compose -p air-quality-github-test exec -T postgres psql -U air_quality -d air_quality_scale -P pager=off -c "SELECT clock_timestamp() AS checked_at, COUNT(*) AS total_observations, COUNT(*) FILTER (WHERE observed_at >= TIMESTAMP '2023-03-01') AS new_observations FROM observations;" | tee results/concurrent_ingestion_after_reads.txt
```

Check producer progress and wait for completion:

```bash
docker logs --tail 5 air-quality-scale-producer
docker wait air-quality-scale-producer
```

The producer should exit with code 0. Check that the consumer subsequently
reports 720 processed observations:

```bash
docker logs --tail 3 air-quality-scale-consumer
```

## Verify final ingestion results

```bash
docker compose -p air-quality-github-test exec -T postgres psql -U air_quality -d air_quality_scale -P pager=off -c "SELECT COUNT(*) AS total_observations, COUNT(*) FILTER (WHERE observed_at >= TIMESTAMP '2023-03-01') AS new_observations FROM observations;" | tee results/concurrent_ingestion_final_counts.txt
docker compose -p air-quality-github-test exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group air-quality-scale-storage --describe | tee results/concurrent_ingestion_offsets.txt
docker compose -p air-quality-github-test run --no-deps --build --rm -e PGDATABASE=air_quality_scale producer python check_scale_ingestion.py
```

Expected results:
- 1,052,496 total observations.
- 720 new observations.
- Kafka committed and end offsets both 720, with zero lag.
- Zero differences in new timestamps and all 12 measurement fields.

The group has no active members after the finite consumer exits;
this is expected.

## Preserve evidence and clean up

Save logs and container exit status before removing the finished containers:

```bash
docker logs air-quality-scale-producer > results/concurrent_ingestion_producer.txt 2>&1
docker logs air-quality-scale-consumer > results/concurrent_ingestion_consumer.txt 2>&1
docker inspect --format '{{.Name}} Status={{.State.Status}} ExitCode={{.State.ExitCode}} Started={{.State.StartedAt}} Finished={{.State.FinishedAt}}' air-quality-scale-producer air-quality-scale-consumer | tee results/concurrent_ingestion_container_status.txt
```

Once both containers have exited successfully:

```bash
docker rm air-quality-scale-producer air-quality-scale-consumer
```

The databases and named volumes remain available.

For a fresh repetition of the entire ingestion experiment, use a fresh
test environment or deliberately reset only the isolated test database,
topic and group. This guide does not automatically delete existing data.

## Interpreting results

The five-second p95 target is a provisional project target.
The script exits unsuccessfully for recorded request failures, but does
not automatically fail when response times exceed that target.

Tests use repeated query windows and warmed caches on one development
machine. Baselines without Kafka and the concurrent-ingestion run also
differ in running services, so their difference is not a pure measurement
of database-write overhead.

The 100-user demand estimate in WORKLOAD.md is a conditional projection,
not a demonstrated throughput capacity or response-time guarantee.

## Repeat the extended response-time measurements

This optional procedure requires the completed scale database
containing 1,052,496 observations after the concurrent-ingestion
experiment.

Stop the streaming services and start PostgreSQL:

```bash
docker compose -p air-quality-github-test stop producer consumer kafka
docker compose -p air-quality-github-test up -d --wait postgres
```

Refresh PostgreSQL statistics:

```bash
docker compose -p air-quality-github-test exec -T postgres psql -U air_quality -d air_quality_scale -v ON_ERROR_STOP=1 -c "ANALYZE observations; ANALYZE stations;"
```

Run the four concurrency levels sequentially:

```bash
for users in 1 5 10 20; do
  docker compose -p air-quality-github-test run --no-deps --build --rm -e PGDATABASE=air_quality_scale -v "$PWD/sql:/sql:ro" -v "$PWD/results:/results" producer python test_archive_load.py --users "$users" --cycles 5 --repeats 3 --label response_projection_repeat
done
```

The different label keeps additional measurements separate from
the original response-projection evidence.

Response times may vary depending on hardware, available resources
and database cache conditions.

## Reproduce the response-time projection

The extended response-time tests were performed using 1, 5,
10 and 20 concurrent users against the completed scale database
containing 1,052,496 observations, without active Kafka ingestion.

The 12 recorded JSON files contain 2,160 measured requests and
are available in the results directory.

To reproduce the analysis and graph from the recorded results,
create a separate Python environment with Matplotlib:

```bash
python3 -m venv /tmp/air-quality-projection-venv
/tmp/air-quality-projection-venv/bin/python -m pip install matplotlib==3.10.8
```

Run the analysis from the repository root:

```bash
/tmp/air-quality-projection-venv/bin/python app/analyze_response_projection.py
```

Expected output:

- 1 user: 0.3540 seconds
- 5 users: 0.3382 seconds
- 10 users: 0.3806 seconds
- 20 users: 0.4407 seconds
- 100 users: 0.8486 seconds (projected)
- R-squared: 0.884

The script generates results/response_projection.png.

Docker and PostgreSQL are not required to reproduce this graph.
The script analyses existing JSON measurements and does not
modify the database.

The extrapolation is an exploratory estimate, not a measured
result or a performance guarantee at 100 users.

The script expects exactly three recorded result files per user
count. Additional test runs should be kept separate from this
recorded result set.
