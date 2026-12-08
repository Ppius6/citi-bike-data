import numpy as np
import pandas as pd
import pytest

from scripts.ml.models import MODELS, seasonal_naive


def monthly_series(months: int = 48, seed: int = 0) -> pd.Series:
    """Rides with a summer peak, slow growth and noise, like the real data."""
    rng = np.random.default_rng(seed)
    t = np.arange(months)
    season = 0.5 * np.sin(2 * np.pi * (t - 3) / 12)
    log_rides = np.log(50_000) + season + 0.005 * t + rng.normal(0, 0.05, months)
    return pd.Series(np.exp(log_rides), index=pd.date_range("2021-01-01", periods=months, freq="MS"))


@pytest.mark.parametrize("name", MODELS)
class TestEveryModel:
    def test_forecasts_the_months_after_the_history(self, name):
        result = MODELS[name](monthly_series(), 3)
        assert list(result.index) == list(pd.date_range("2025-01-01", periods=3, freq="MS"))

    def test_range_contains_the_forecast(self, name):
        result = MODELS[name](monthly_series(), 3)
        assert ((result["low"] <= result["forecast"]) & (result["forecast"] <= result["high"])).all()

    def test_forecasts_are_positive(self, name):
        assert (MODELS[name](monthly_series(), 3)["low"] > 0).all()

    def test_rejects_a_gap_in_the_history(self, name):
        history = monthly_series().drop(pd.Timestamp("2023-06-01"))
        with pytest.raises(ValueError, match="consecutive"):
            MODELS[name](history, 3)

    def test_rejects_too_short_a_history(self, name):
        with pytest.raises(ValueError, match="at least"):
            MODELS[name](monthly_series(months=12), 3)


class TestSeasonalNaive:
    def test_repeats_the_same_months_last_year(self):
        history = monthly_series()
        result = seasonal_naive(history, 3)
        assert result["forecast"].to_numpy() == pytest.approx(history.iloc[-12:-9].to_numpy())

    def test_refuses_more_than_a_year_ahead(self):
        with pytest.raises(ValueError, match="at most 12"):
            seasonal_naive(monthly_series(), 13)