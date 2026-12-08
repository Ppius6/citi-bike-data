"""
MLflow tracking for forecasting runs (docs/governance/decisions/0015, section 10).

Every run records what it was built from: the git commit, whether the working
tree had uncommitted changes, and a fingerprint of the training data. The
parent run of each session also keeps the dbt manifest, so a result can be
traced to the exact code and models that produced its data.

The server address comes from MLFLOW_TRACKING_URI, set for the worker in
docker-compose.yml.
"""

import hashlib
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import mlflow
import pandas as pd

EXPERIMENT = "monthly-rides"
PROJECT_DIR = Path(__file__).resolve().parents[2]
DBT_MANIFEST = PROJECT_DIR / "dbt" / "target" / "manifest.json"


def _git(*args: str) -> str:
    result = subprocess.run(["git", *args], cwd=PROJECT_DIR, capture_output=True, text=True, check=True)
    return result.stdout.strip()


def git_state() -> dict[str, str]:
    return {"git_commit": _git("rev-parse", "HEAD"), "git_dirty": str(bool(_git("status", "--porcelain")))}


def data_state(rides: pd.Series) -> dict[str, str]:
    """Identify the training data, so a revised month gives a different fingerprint."""
    rows = "\n".join(f"{month:%Y-%m},{value}" for month, value in rides.items())
    return {
        "data_first_month": f"{rides.index[0]:%Y-%m}",
        "data_last_month": f"{rides.index[-1]:%Y-%m}",
        "data_months": str(len(rides)),
        "data_sha256": hashlib.sha256(rows.encode()).hexdigest(),
    }


@contextmanager
def tracked_session(name: str, lineage: dict[str, str]) -> Iterator[None]:
    """A parent run holding the lineage; model runs started inside it are nested under it."""
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=name):
        mlflow.set_tags(lineage)
        if DBT_MANIFEST.exists():
            mlflow.log_artifact(str(DBT_MANIFEST), artifact_path="dbt")
        yield


def log_model_run(params: dict, metrics: dict[str, float], results: pd.DataFrame, lineage: dict[str, str]) -> None:
    with mlflow.start_run(run_name=f"{params['model']} {params['months_ahead']}m", nested=True):
        mlflow.set_tags(lineage)
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
        mlflow.log_table(results.reset_index().astype({"month_start": str}), artifact_file="backtest.json")