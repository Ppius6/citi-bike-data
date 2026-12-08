"""
Rolling-origin backtest for the monthly forecast.

For each target month, a model is trained only on the months that would have
been available when the forecast was made, then scored against what happened.
With data through month M the forecast covers M+2 and M+3, so a target month
is forecast from a history ending two or three months before it.

Each model and horizon is logged to MLflow as a run nested under one session.
"""

import argparse
import warnings

import pandas as pd

from scripts.ml.data import load_monthly_features
from scripts.ml.metrics import bias, coverage, longest_same_sign_run, wape
from scripts.ml.models import MODELS, Model
from scripts.ml.tracking import data_state, git_state, log_model_run, tracked_session

EVALUATION_MONTHS = 12
MONTHS_AHEAD = (2, 3)  # the 1-step and 2-step forecasts in decision 0015


def backtest(rides: pd.Series, model: Model, months_ahead: int, evaluation_months: int) -> pd.DataFrame:
    """Forecast each of the last `evaluation_months` months from the history before it."""
    rows = []
    for target in rides.index[-evaluation_months:]:
        history = rides[: target - pd.DateOffset(months=months_ahead)]
        forecast = model(history, months_ahead).loc[target]
        rows.append({"month_start": target, "actual": rides[target], **forecast})
    return pd.DataFrame(rows).set_index("month_start")


def scores(results: pd.DataFrame) -> dict[str, float]:
    actual, forecast = results["actual"].tolist(), results["forecast"].tolist()
    return {
        "wape": wape(actual, forecast),
        "bias": bias(actual, forecast),
        "coverage": coverage(actual, results["low"].tolist(), results["high"].tolist()),
        "longest_same_sign_run": longest_same_sign_run(actual, forecast),
    }

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Rolling-origin backtest of the monthly forecast models.")
    parser.add_argument("--train-start", help="First month of training data, as YYYY-MM. Default: all history.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    rides = load_monthly_features()["rides"]
    if args.train_start:
        rides = rides[args.train_start:]
    train_start = f"{rides.index[0]:%Y-%m}"
    lineage = {**git_state(), **data_state(rides)}
    first, last = rides.index[-EVALUATION_MONTHS], rides.index[-1]
    print(f"Rolling-origin backtest, {first:%Y-%m} to {last:%Y-%m}, trained from {train_start}\n")
    print(f"{'model':<16} {'ahead':>5} {'WAPE':>7} {'bias':>7} {'coverage':>9} {'run':>4}")
    with tracked_session(f"backtest from {train_start}", lineage):
        for months_ahead in MONTHS_AHEAD:
            for name, model in MODELS.items():
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")  # statsmodels fit warnings, one per month
                    results = backtest(rides, model, months_ahead, EVALUATION_MONTHS)
                s = scores(results)
                params = {"model": name, "months_ahead": months_ahead, "evaluation_months": EVALUATION_MONTHS,
                          "train_start": f"{rides.index[0]:%Y-%m}"}
                log_model_run(params, s, results, lineage)
                print(f"{name:<16} {months_ahead:>5} {s['wape']:>7.1%} {s['bias']:>+7.1%} "
                      f"{s['coverage']:>9.0%} {s['longest_same_sign_run']:>4}")
            print()
            
if __name__ == "__main__":
    main()