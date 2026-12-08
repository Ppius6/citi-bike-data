"""
Candidate models for the monthly ride forecast 

Every model has the same shape where it takes the monthly history up to the last
month with data and returns forecasts for the next `steps` months, each with
an 80% range. The backtest and the monthly run can then treat models alike.

Models are fitted on log(rides), so that seasonal swings act as percentages
(winter is a share of summer and not a fixed number of rides fewer) with ranges
being wider in busy months. Back-transformed forecasts are medians.
"""

from collections.abc import Callable

import numpy as np
import pandas as pd
from statsmodels.tsa.exponential_smoothing.ets import ETSModel
from statsmodels.tsa.statespace.sarimax import SARIMAX

SEASON = 12
INTERVAL_ALPHA = 0.2

Model = Callable[[pd.Series, int], pd.DataFrame]


def _future_months(history: pd.Series, steps: int) -> pd.DatetimeIndex:
    return pd.date_range(history.index[-1] + pd.offsets.MonthBegin(1), periods=steps, freq="MS")


def _check_history(history: pd.Series, minimum: int) -> None:
    if len(history) < minimum:
        raise ValueError(f"needs at least {minimum} months of history, got {len(history)}")
    expected = pd.date_range(history.index[0], periods=len(history), freq="MS")
    if not history.index.equals(expected):
        raise ValueError("history must be consecutive months indexed by month start")


def _result(months: pd.DatetimeIndex, log_mean, log_low, log_high) -> pd.DataFrame:
    return pd.DataFrame(
        {"forecast": np.exp(log_mean), "low": np.exp(log_low), "high": np.exp(log_high)},
        index=months,
    )


def seasonal_naive(history: pd.Series, steps: int) -> pd.DataFrame:
    """Same month last year. The range comes from past year-on-year changes."""
    _check_history(history, SEASON + 2)
    if steps > SEASON:
        raise ValueError(f"seasonal naive forecasts at most {SEASON} months ahead")
    log_history = np.log(history)
    year_on_year = (log_history - log_history.shift(SEASON)).dropna()
    low_change, high_change = year_on_year.quantile([INTERVAL_ALPHA / 2, 1 - INTERVAL_ALPHA / 2])
    point = log_history.iloc[-SEASON:].iloc[:steps].to_numpy()
    return _result(_future_months(history, steps), point, point + low_change, point + high_change)



def ets(history: pd.Series, steps: int) -> pd.DataFrame:
    """Exponential smoothing: a damped trend plus a seasonal pattern that adapt over time."""
    _check_history(history, 2 * SEASON + 2)
    model = ETSModel(
        np.log(history).asfreq("MS"),
        error="add", trend="add", damped_trend=True, seasonal="add", seasonal_periods=SEASON,
    )
    fitted = model.fit(disp=False)
    frame = fitted.get_prediction(start=len(history), end=len(history) + steps - 1).summary_frame(
        alpha=INTERVAL_ALPHA
    )
    return _result(_future_months(history, steps), frame["mean"], frame["pi_lower"], frame["pi_upper"])



def sarima(history: pd.Series, steps: int) -> pd.DataFrame:
    """Seasonal ARIMA (0,1,1)(0,1,1)12, the 'airline' model: change on last month and last year."""
    _check_history(history, 2 * SEASON + 2)
    model = SARIMAX(np.log(history).asfreq("MS"), order=(0, 1, 1), seasonal_order=(0, 1, 1, SEASON))
    fitted = model.fit(disp=False)
    frame = fitted.get_forecast(steps).summary_frame(alpha=INTERVAL_ALPHA)
    return _result(
        _future_months(history, steps), frame["mean"], frame["mean_ci_lower"], frame["mean_ci_upper"]
    )


MODELS: dict[str, Model] = {"seasonal_naive": seasonal_naive, "ets": ets, "sarima": sarima}