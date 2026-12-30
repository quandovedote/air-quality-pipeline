# Analyse measured archive response times and plot an exploratory projection.
# Read existing JSON evidence without connecting to the database.

import json
from pathlib import Path
from statistics import correlation, linear_regression, mean

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


results = Path(__file__).resolve().parents[1] / "results"
users = [1, 5, 10, 20]
means = []

# Combine individual measurements across three repetitions.
for count in users:
    files = sorted(
        results.glob(f"response_projection_{count}users_*.json")
    )

    if len(files) != 3:
        raise ValueError(f"Expected three result files for {count} users")

    times = []
    repeats = set()

    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))

        expected = dict(
            users=count,
            cycles=5,
            repeats=3,
            think_seconds=5,
            label="response_projection",
        )

        if data["settings"] != expected or data["observations"] != 1052496:
            raise ValueError(f"Unexpected test configuration: {path.name}")

        repeats.add(data["repeat"])
        records = data["requests"]

        if len(records) != count * 20 or any(
            row["status"] != "ok" for row in records
        ):
            raise ValueError(f"Invalid test results: {path.name}")

        times.extend(row["response_ms"] / 1000 for row in records)

    if repeats != {1, 2, 3}:
        raise ValueError(f"Invalid repetitions for {count} users")

    means.append(mean(times))

# Fit a linear regression model to the four measured means.
slope, intercept = linear_regression(users, means)
projected = intercept + slope * 100
r_squared = correlation(users, means) ** 2

for count, value in zip(users, means):
    print(f"{count:3} users: {value:.4f} s (measured mean)")

print(f"100 users: {projected:.4f} s (projected mean)")
print(f"R-squared: {r_squared:.3f}")

# Distinguish measured results from the untested extrapolation.
fig, ax = plt.subplots(figsize=(8, 4.8))

ax.scatter(
    users, means, color="#176B87",
    zorder=3, label="Measured means"
)

ax.plot(
    [1, 20],
    [intercept + slope, intercept + 20 * slope],
    color="#176B87",
    label="Linear fit (1–20 users)"
)

ax.plot(
    [20, 100],
    [intercept + 20 * slope, projected],
    color="#A65E19",
    linestyle="--",
    label="Extrapolation (untested)"
)

ax.scatter(
    [100], [projected],
    color="#A65E19", marker="D", zorder=3
)

ax.annotate(
    f"{projected:.3f} s estimate",
    (100, projected),
    xytext=(-8, 12),
    textcoords="offset points",
    ha="right"
)

ax.set(
    title="Mean response time by concurrent analyst count",
    xlabel="Concurrent users",
    ylabel="Mean response time (seconds)",
    xlim=(0, 105),
    ylim=(0, 1.05)
)

ax.set_xticks([1, 5, 10, 20, 40, 60, 80, 100])
ax.grid(axis="y", alpha=0.25)
ax.legend(loc="upper left")

fig.text(
    0.5, 0.015,
    "Read-only workload; four report types; 5 s pauses; no active Kafka ingestion.",
    ha="center",
    fontsize=9
)

fig.tight_layout(rect=(0, 0.04, 1, 1))

output = results / "response_projection.png"
fig.savefig(output, dpi=160)
plt.close(fig)

print(f"Saved graph: {output}")
