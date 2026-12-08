import numpy as np
import pandas as pd
import pytest

from scripts.ml.backtest import backtest, scores
from scripts.ml.models import seasonal_naive


def monthly_rides(months: int = 36) -> pd.Series:
    values = 1_000 + 100 * np.arange(months)
    return pd.Series(values, index=pd.date_range("2023-01-01", periods=months, freq="MS"), dtype=float)


class SpyModel:
    """Records the last month of each history it is given and forecasts a constant."""

    def __init__(self):
        self.history_ends = []

    def __call__(self, history: pd.Series, steps: int) -> pd.DataFrame:
        self.history_ends.append(history.index[-1])
        months = pd.date_range(history.index[-1] + pd.offsets.MonthBegin(1), periods=steps, freq="MS")
        return pd.DataFrame({"forecast": 1.0, "low": 0.0, "high": 2.0}, index=months)


@pytest.mark.parametrize("months_ahead", [2, 3])
def test_history_ends_months_ahead_before_each_target(months_ahead):
    rides, spy = monthly_rides(), SpyModel()
    results = backtest(rides, spy, months_ahead, evaluation_months=6)
    expected_ends = [target - pd.DateOffset(months=months_ahead) for target in results.index]
    assert spy.history_ends == expected_ends


def test_one_row_per_evaluation_month():
    results = backtest(monthly_rides(), SpyModel(), 2, evaluation_months=6)
    assert list(results.index) == list(monthly_rides().index[-6:])


def test_actuals_come_from_the_series():
    rides = monthly_rides()
    results = backtest(rides, SpyModel(), 2, evaluation_months=6)
    assert results["actual"].tolist() == rides.iloc[-6:].tolist()


def test_seasonal_naive_backtest_is_the_same_month_last_year():
    rides = monthly_rides()
    results = backtest(rides, seasonal_naive, 2, evaluation_months=6)
    assert results["forecast"].to_numpy() == pytest.approx(rides.shift(12).iloc[-6:].to_numpy())


def test_scores_use_the_shared_metrics():
    results = pd.DataFrame({"actual": [100.0, 100.0], "forecast": [110.0, 90.0], "low": [95.0, 95.0],
                            "high": [105.0, 105.0]})
    assert scores(results) == {"wape": pytest.approx(0.1), "bias": 0, "coverage": 1, "longest_same_sign_run": 1}