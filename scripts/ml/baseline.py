"""
Baseline report: how well "same month last year" forecasts monthly rides
"""

import os
from statistics import correlation

import clickhouse_connect

from scripts.ml.metrics import bias, longest_same_sign_run, wape

EVALUATION_MONTHS = 12
SUMMER_MONTHS = range(4, 11)  # April to October

QUERY = """
    SELECT month_start, month_of_year, rides, rides_same_month_last_year AS baseline, temp_anomaly_c
    FROM ml.ml_monthly_features
    WHERE rides_same_month_last_year IS NOT NULL
    ORDER BY month_start
"""

def fetch_months() -> list[dict]:
    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=8123,
        username="data_engineer",
        password=os.environ["CLICKHOUSE_ENGINEER_PASSWORD"],
    )
    return list(client.query(QUERY).named_results())


def error_pct(row: dict) -> float:
    return (row["baseline"] - row["rides"]) / row["rides"] * 100

def print_scores(label: str, rows: list[dict]) -> None:
    actuals = [r["rides"] for r in rows]
    forecasts = [r["baseline"] for r in rows]
    print(f"{label:<20} WAPE {wape(actuals, forecasts):6.1%}   bias {bias(actuals, forecasts):+6.1%}")

def print_months(rows: list[dict]) -> None:
    print(f"\n{'month':<10} {'rides':>8} {'baseline':>9} {'error':>7} {'temp anomaly':>13}")
    for r in rows:
        print(f"{r['month_start']:%Y-%m}    {r['rides']:>8,} {r['baseline']:>9,} "
              f"{error_pct(r):>+6.1f}% {r['temp_anomaly_c']:>+10.2f} °C")

def print_weather_link(label: str, rows: list[dict]) -> None:
    errors = [error_pct(r) for r in rows]
    anomalies = [r["temp_anomaly_c"] for r in rows]
    print(f"{label:<34} r = {correlation(errors, anomalies):+.2f}  ({len(rows)} months)")

def main() -> None:
    history = fetch_months()
    recent = history[-EVALUATION_MONTHS:]
    actuals = [r["rides"] for r in recent]
    forecasts = [r["baseline"] for r in recent]

    print(f"Baseline: same month last year, {recent[0]['month_start']:%Y-%m} to {recent[-1]['month_start']:%Y-%m}\n")
    print_scores("All months", recent)
    print_scores("April to October", [r for r in recent if r["month_of_year"] in SUMMER_MONTHS])
    print_scores("November to March", [r for r in recent if r["month_of_year"] not in SUMMER_MONTHS])
    print(f"\nLongest run of same-sign errors: {longest_same_sign_run(actuals, forecasts)} months "
          "(decision 0015 alerts at 4)")

    print_months(recent)

    print("\nError against temperature anomaly (negative r: colder months are over-forecast)")
    print_weather_link("Last 12 months", recent)
    print_weather_link("All months with a baseline", history)


if __name__ == "__main__":
    main()

