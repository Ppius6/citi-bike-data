import re

import pandas as pd

from scripts.ml.tracking import data_state, git_state


def rides(values: list[float]) -> pd.Series:
    return pd.Series(values, index=pd.date_range("2025-01-01", periods=len(values), freq="MS"))


def test_data_state_describes_the_range():
    state = data_state(rides([10, 20, 30]))
    assert (state["data_first_month"], state["data_last_month"], state["data_months"]) == ("2025-01", "2025-03", "3")


def test_fingerprint_is_stable_for_the_same_data():
    assert data_state(rides([10, 20, 30]))["data_sha256"] == data_state(rides([10, 20, 30]))["data_sha256"]


def test_a_revised_month_changes_the_fingerprint():
    # Like October 2026 gaining 380 rides when November's file arrived
    assert data_state(rides([10, 20, 30]))["data_sha256"] != data_state(rides([10, 20, 31]))["data_sha256"]


def test_git_state_reports_a_full_commit():
    state = git_state()
    assert re.fullmatch(r"[0-9a-f]{40}", state["git_commit"])
    assert state["git_dirty"] in ("True", "False")