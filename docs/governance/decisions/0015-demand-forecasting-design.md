# 0015: Demand forecasting: targets, horizon, evaluation and promotion

- Status: Accepted
- Date: 2026-12-06
- Decided by: Pius (data owner)
- Review: after the first three monthly cycles in production, and whenever a new forecast level (step 2 onward) is added

## Context

The project will add machine learning to forecast ride demand, partly to learn the MLOps lifecycle end to end. Before any model is built, the target, horizon, evaluation and promotion rules need to be fixed, so that later results are judged against rules set in advance rather than chosen after seeing them.

Constraints from the data:

- **Data arrives monthly**, between the 3rd and 9th of the following month ([0007](0007-month-processed-only-after-every-layer.md)). When a month's data lands, the next month is already under way.
- **The history is short at the monthly level:** 69 complete months, February 2021 to October 2026. Early 2021 is far lower than later years (February 2021 had 4,800 rides against 45,186 in February 2025).
- **A simple seasonal baseline is already strong.** Forecasting each month as "the same month last year" gave these errors over November 2025 to October 2026:

| Period | Baseline error (WAPE) |
|---|---|
| All 12 months | 9.5% |
| April to October | 4.9% |
| November to March | 22.7% |

  Winter totals are smaller and swing with weather. February 2026 had 25,568 rides against 45,186 a year earlier (baseline error +77%). Rides that month started at an average of −1.9 °C against 1.3 °C in February 2025, so colder weather is the likely cause, not confirmed.

## Decision

### 1. What is forecast

Forecasts form a hierarchy, built in steps that each reuse the same pipeline:

| Step | Forecast | Method |
|---|---|---|
| 1 | **Total trips per month**, for the whole system | Classical time series (seasonal baseline, exponential smoothing, SARIMA). Too few points for machine learning |
| 2 | Daily totals, by rider type | Adds weather and calendar effects |
| 3 | Departures per station, day and rider type | LightGBM. All higher levels become sums of this forecast (bottom-up) |
| 4 | Trips by hour | The daily forecast times each station's typical hourly profile |
| 5 | Arrivals, then net flow per station | The rebalancing question |

Step 1 comes first, so the whole MLOps pipeline is built around a simple model before the model gets complex.

### 2. Cadence and horizon

- A new forecast is made **once a month**, after the data pipeline has processed a new month.
- With data through month M, it forecasts **M+2 and M+3**. For example, November's data arrives in early December, and the forecast covers December (the current month) and January. These are called the 1-step and 2-step forecasts.

### 3. External drivers: holidays and weather

Demand depends on the calendar and the weather, so both are inputs, with one rule: **a forecast may only use information that exists when it is made.**

| Driver | Known in advance? | Used for |
|---|---|---|
| Calendar: days, weekend days, working days | Yes | Forecast inputs |
| Public holidays: US federal and New Jersey state | Yes | Forecast inputs. Held as reference data (a dbt seed, [0009](0009-reference-data-as-dbt-seeds.md)) and added to `dim_date` |
| **Actual** weather: temperature, precipitation, wet and snow days | **No**, not for a future month | Explaining errors after the actuals arrive (diagnosis), never as a forecast input |
| **Normal** weather for the calendar month | Yes | Forecast inputs. Computed only from earlier years, so it never includes the month being forecast |
| Weather forecasts | Partly (about 16 days ahead) | Considered for step 2 onward, for the first weeks of the horizon |

Weather comes from Open-Meteo's hourly history for one point covering the area. Using actual weather as an input would make a backtest look better than any real forecast could be, because the model would be given information it can't have in practice.

### 4. Baseline

Every model is compared with **the same month last year**. A model that can't beat it is not used.

### 5. Forecasts are kept unchanged

`marts.demand_forecast` is **append-only**. Each forecast records the target period, when it was made, the model version, the predicted value and an 80% range (low and high). Forecasts are never overwritten, because a forecast that has been replaced can't be evaluated.

### 6. Each monthly cycle, in this order

1. **Evaluate** the saved forecasts for the month that just arrived, before that month is used for training.
2. **Check** them against the thresholds in section 7; alert and diagnose a breach, using the actual weather to separate weather from model error.
3. **Retrain** a challenger on all data up to the new month.
4. **Compare** challenger and champion on the same rolling backtest.
5. **Promote** the challenger only if it passes the gate; otherwise keep the champion.
6. **Forecast** the next two months with the winner and save the forecast.

Evaluating before retraining keeps the evaluation honest: a model is never judged on data it was trained on.

### 7. Accuracy thresholds (step 1, monthly totals)

| Check | Threshold | On breach |
|---|---|---|
| Month's actual inside the forecast's 80% range | Expected about 8 months in 10 | Investigate the cause (see 8) |
| Rolling 12-month WAPE | Below the baseline's over the same months | Investigate; the model isn't earning its keep |
| Interval coverage, rolling 12 months | Between 70% and 90% | Ranges are too narrow or too wide: recalibrate |
| Bias | No 4 consecutive months of errors with the same sign | Investigate a systematic gap |

Thresholds are judged on rolling 12-month figures, not single months, because winter error is several times summer error and one bad month says little on its own.

### 8. A breach is diagnosed before anything is changed

| Cause | Response |
|---|---|
| Data problem | Fix the data and record an incident. Don't retrain on bad data |
| One-off event, such as extreme weather | Note it; no change |
| Missing information, such as a holiday the model doesn't know | Add a feature and test it as a challenger |
| A lasting change in demand | Retraining handles it; consider giving recent months more weight |
| Ranges too narrow or too wide | Recalibrate the intervals |

### 9. Promotion gate

A challenger becomes champion only if, on a rolling backtest over the last 12 months (train up to each month, forecast it, never using later data):

- its WAPE is **at least 10% lower than the baseline's** (for example 8.5% or less against 9.5%), and
- its WAPE is **lower than the current champion's**.

Promotion moves the `champion` alias in MLflow to the new version. Rollback moves it back and is recorded as an incident.

### 10. Lineage

Every training run records the git commit, the dbt manifest and the source files it was trained on, so any saved forecast can be traced to the code and data behind it.

## Out of scope

| Question | Why not |
|---|---|
| Whether a station will be empty at a given moment | Needs live dock status (the GBFS feed); this data is a month old |
| Predictions about individual riders | The data has no rider IDs, and adding personal data would end [0004](0004-indefinite-retention-for-public-data.md) |
| Revenue | The data has no prices |

## Alternatives considered

- **Start with station-level machine learning:** more useful, but the pipeline and the model would be learned at the same time, and the model's complexity would hide pipeline problems.
- **Forecast only the month after the current one:** simpler, but the current month is when a forecast is most useful, and comparing 1-step with 2-step forecasts shows how far ahead the model can be trusted.
- **Judge accuracy month by month:** winter's larger, weather-driven errors would set off alarms every year without anything being wrong.
- **Overwrite each forecast when a newer one is made:** keeps the table small, but removes the ability to measure accuracy at all.

## Consequences

- MLflow is added to the stack, using the existing Postgres for its database and MinIO for model files.
- `marts.demand_forecast` and `marts.forecast_accuracy` join the reporting layer. They and the model files need entries in the [data register](../data_register.md) (classification and retention) when they are created.
- The thresholds in sections 7 and 9 are starting values from one year of baseline errors. They are reviewed after three monthly cycles and changed only with a new decision record.
- Early 2021 may distort a model trained on the full history. Phase 2 tests whether to start the training data later.
- Steps 2 to 5 each need their own thresholds before they go into production, because accuracy expectations differ by level.

## Implementation

Phase 1 (data and baseline), 2026-12-07:

| Piece | Where |
|---|---|
| US federal and New Jersey holidays | `dbt/seeds/reference/holidays.csv`, generated by `scripts/ml/generate_holiday_seed.py`; `is_holiday` and `holiday_name` in `dim_date` |
| Monthly features, one row per complete month | `ml.ml_monthly_features`; each column's `meta.role` marks it as a key, the target, a forecast input or diagnosis only |
| Point-in-time check on normal temperature | `dbt/tests/ml_normal_temp_uses_earlier_years_only.sql`; seen failing with 12 rows when the window included the current month |
| Accuracy metrics | `scripts/ml/metrics.py` (WAPE, bias, coverage, longest same-sign run), tested in `tests/test_ml_metrics.py` |
| Baseline report | `scripts/ml/baseline.py` |

- The baseline report reproduces the figures in Context: 9.5% overall, 4.9% April to October, 22.7% November to March.
- All five months from November 2025 to March 2026 were over-forecast. That breaks the "4 consecutive months" bias rule in section 7, so the baseline would have raised an alert in March.
- Over the last 12 months, baseline error and temperature anomaly correlate at r = −0.78. March 2026 was over-forecast by 17.8% despite normal temperatures, so lower winter demand is a second likely cause alongside the cold.
- Python reads ClickHouse with `clickhouse-connect`, now a declared dependency; `holidays` is a development dependency used only by the seed generator.
- The newest month is provisional, and that an evaluation is re-scored once the next file arrives.