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

## Ten-year archive preparation and verification

A separate database, air_quality_scale, was copied from the original
database and extended to cover March 2013–February 2023.

The archive contained 1,051,776 observations:
420,768 original observations and 631,008 synthetic observations.

Synthetic records repeat the original measurements and missing values
every 1461 days, using later timestamps. They are engineering test data,
not additional real observations or forecasts.

The extension was loaded directly through SQL to prepare the archive.
This preparation was separate from the Kafka ingestion test.

All 631,008 synthetic records matched their original measurement fields.
Independent source-based calculations also matched all 1,440 rows in
the ten-year monthly report.

## Larger-archive and concurrent-ingestion results

The following means combine successful measured requests across all
three repetitions. Each report had an equal share of requests.

| Workload | Users | Mean response time |
|---|---:|---:|
| Original reporting windows within the ten-year archive | 1 | 0.1642 seconds |
| Original reporting windows within the ten-year archive | 20 | 0.1863 seconds |
| Workload including the full ten-year monthly report | 1 | 0.3183 seconds |
| Workload including the full ten-year monthly report | 20 | 0.4459 seconds |
| Same archive-wide workload during Kafka ingestion | 20 | 0.4887 seconds |

All measured requests completed without errors or timeouts.

During concurrent ingestion, the highest per-repetition p95 response
times were 2.188 seconds for the ten-year monthly report,
0.982 seconds for quarterly comparisons, 0.012 seconds for hourly
investigation and 0.871 seconds for data-quality reports.
All met the provisional five-second target.

The producer delivered 720 new observations with a one-second pause
between acknowledged sends. This represents an accelerated feed,
approximately 300 times the average rate of 12 hourly stations.

Database checks showed growth from zero to 393 new observations
between the pre-test and post-read checks. Producer and consumer logs
recorded ongoing ingestion during the read tests.

After delivery finished, all 720 observations were stored and Kafka
lag was zero. CSV comparisons confirmed their expected timestamps
and all 12 measurement fields, including missing values.

The final scale database contained 1,052,496 observations.
The historical report windows did not include the newly appended dates.

## Projection for 100 users

The projection assumes the same equal report mix, one outstanding
request per user and five seconds of reading time between requests.

Estimated request demand = users / (reading time + mean response time).

If the measured mean response of 0.4887 seconds remained unchanged:

100 / (5 + 0.4887) = approximately 18.22 queries per second.

This is conditional demand extrapolation, not a measured capacity
or response-time guarantee. Higher contention could increase response
times, and the five-second pauses would then reduce request frequency.

The tests demonstrated the defined workload at 20 users. They did not
establish maximum throughput or verify the five-second target at
100 users. Repeated query windows and warmed caches also limit
generalisation to other access patterns.

For a future 100-user application, connection pooling could limit
database sessions while serving more application users. The current
100-connection setting must also accommodate ingestion and administration;
it should not be treated as capacity for 100 dedicated analyst sessions.

## Extended response-time projection for 100 users

Following additional tutor feedback, the archive-wide workload
was tested with 1, 5, 10 and 20 concurrent users without active
Kafka ingestion.

The database contained 1,052,496 observations. Each user count
was tested three times, using the same four reports, five
measured cycles and five-second pauses between requests.

All 2,160 measured queries completed without errors or timeouts.

| Users | Successful queries | Mean response time |
|---|---:|---:|
| 1 | 60 | 0.3540 s |
| 5 | 300 | 0.3382 s |
| 10 | 600 | 0.3806 s |
| 20 | 1,200 | 0.4407 s |

A simple linear regression was fitted to the four measured
workload means:

R(u) = 0.331869 + 0.005167 × u

Here, u represents the number of concurrent users and R(u)
represents the estimated mean response time in seconds.

The model produces an estimated mean response time of
approximately 0.849 seconds at 100 users, with R² = 0.884.

![Response-time projection](results/response_projection.png)

The solid line represents the fitted trend within the measured
range. The dashed line represents extrapolation beyond 20 users.

The estimate is based on four measured concurrency levels and
assumes that the observed relationship continues beyond the
tested range. Resource contention, connection limits and
nonlinear performance degradation could invalidate this assumption.

This projection applies to the read-only workload. It does not
predict performance during concurrent Kafka ingestion, establish
maximum database capacity or demonstrate that the five-second
p95 target would be met at 100 users.

The analysis is reproducible using
app/analyze_response_projection.py and the 12 JSON result files
with the response_projection label.