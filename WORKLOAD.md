# Analyst workload and performance test plan

## Operational scenario

The proposed service supports environmental analysts reviewing hourly
observations from 12 monitoring stations.

Analysts use four reports:
- Monthly station comparisons over one year.
- Quarterly comparisons over three years.
- Hourly investigation of three stations over one week.
- Monthly data-quality reviews across all stations over three years.

Monthly and quarterly averages include only complete days.
Coverage and excluded-day counts remain visible. Different stations
may have different included days, which limits direct comparisons.

## Archive sizes

The initial tests use the original four-year archive:
420,768 observations across 12 stations.

A later test will use a synthetic ten-year archive with approximately
1.05 million observations. Synthetic records will be identified as
test data, not additional real measurements or predictions.

## Simulated users

Test 1, 5, 10 and 20 concurrent database sessions.

Each session represents an active analyst. It executes one query at
a time and waits five seconds after receiving the result before
requesting another report.

Each session cycles through all four reports, starting at a different
position in the cycle. This gives each report an equal share of requests.

These tests represent direct database use. They do not measure a
dashboard or web application.

## Measurements

For each user count:
- Run one unmeasured cycle of all four reports per session as warm-up.
- Measure five further cycles per session.
- Repeat the test three times.
- Record query response times, including fetching the results.
- Report median and 95th-percentile response times by report.
- Record completed queries per second, errors and timeouts.

Set a 30-second database statement timeout.

Use a provisional target of a 95th-percentile response time below
five seconds for each report, with no errors or timeouts at 20 users.
This is a project target, not an IU requirement or a measured result.

## Ingestion during analysis

First measure reads without ingestion to establish a baseline.
Then repeat with new observations arriving through Kafka while
analysts query the database.

Verify that the new records are stored correctly and that the
consumer catches up after delivery finishes.

## Projection for 100 users

Use measured throughput and response times to assess the demand
from 100 users with the same workload and five-second waiting time.

Clearly state assumptions and capacity limitations. Results for
100 users will be projections, not measured performance guarantees.

## Original-archive baseline results

Tests used 420,768 observations, without concurrent ingestion.
Each session waited five seconds between requests.

The development Mac had 8 logical CPUs and 8 GiB RAM.
Docker had access to 8 logical CPUs and approximately 3.8 GiB RAM.
PostgreSQL used 128 MB shared buffers and 4 MB work_mem.

All measured requests completed without errors or timeouts.

| Users | Measured queries across three repetitions | Successful queries/second |
|---|---:|---:|
| 1 | 60 | 0.204–0.205 |
| 5 | 300 | 1.022–1.024 |
| 10 | 600 | 2.033–2.038 |
| 20 | 1,200 | 4.039–4.046 |

At 20 users, the highest per-repetition 95th-percentile response
times were 239 ms for monthly comparisons, 549 ms for quarterly
comparisons, 8 ms for hourly investigations and 468 ms for
data-quality reports.

All reports met the provisional five-second target at 20 users.
Throughput includes simulated reading pauses and does not
represent maximum database capacity.

Raw measurements are saved in the results directory.
These results do not establish performance for 100 users,
a ten-year archive or concurrent ingestion.