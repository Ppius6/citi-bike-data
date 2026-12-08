"""
Read the forecasting tables from ClickHouse.

Uses the engineering account dbt uses; the password comes from the
environment, so this runs inside the worker.
"""

import os

import clickhouse_connect
import pandas as pd
from clickhouse_connect.driver.client import Client


def clickhouse_client() -> Client:
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        port=8123,
        username="data_engineer",
        password=os.environ["CLICKHOUSE_ENGINEER_PASSWORD"],
    )


def load_monthly_features() -> pd.DataFrame:
    """ml.ml_monthly_features, one row per complete month, indexed by month start."""
    frame = clickhouse_client().query_df("SELECT * FROM ml.ml_monthly_features ORDER BY month_start")
    frame["month_start"] = pd.to_datetime(frame["month_start"])
    return frame.set_index("month_start").asfreq("MS")