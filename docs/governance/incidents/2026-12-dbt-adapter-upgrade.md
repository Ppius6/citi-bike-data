# Incident: pipeline failed after a dbt adapter upgrade

- Status: Resolved
- Detected: 2026-12-08
- Resolved: 2026-12-08
- Owner: Pius
- Severity: Low. The November file was delayed by about 20 minutes; no data was wrong.

## Summary

Rebuilding the worker image to add statsmodels also upgraded dbt-core from 1.11 to 1.12.8 and dbt-clickhouse to 1.10.4, because `requirements.txt` only set minimum versions. dbt-clickhouse 1.10.4 sends the setting `lightweight_deletes_sync`, which ClickHouse 24.3 does not know, so every dbt command against ClickHouse failed.

## Detection

The scheduled run for `JC-202611-citibike-tripdata.zip` failed at `dbt_seed` after three attempts. dbt reported "Failed to create gold database"; the underlying error was `Code: 115 ... Setting lightweight_deletes_sync is neither a builtin setting ...`.

## Impact

- The November file was downloaded, loaded into bronze and passed the Soda checks. Silver, gold and the marts were not changed.
- The watermark was not advanced (decision 0007), so the file stayed pending, and the loader's duplicate check prevented a second bronze load on the rerun.

## Cause

Two dependency lists were kept by hand: `pyproject.toml` with `uv.lock` for the laptop, and `requirements.txt` for the image. Only the lock file pinned exact versions, so the image installed whatever was newest when it was built.

## Resolution

- `requirements.txt` is now generated from `uv.lock` with `uv export`, so the image and the laptop install the same versions (dbt-core 1.11.8, dbt-clickhouse 1.10.0).
- The pipeline was rerun and completed; November reached gold with 84,042 rides.

## Follow-up

- Upgrading dbt or its adapters is now a deliberate change to `uv.lock`, tested against ClickHouse 24.3 before the image is rebuilt.
- The MLflow server image pins its versions too (`infra/mlflow/Dockerfile`), after a second default-changed-between-versions problem: SQLAlchemy 2.1 picks the psycopg 3 driver for `postgresql://` URLs, so the backend URL names `postgresql+psycopg2` explicitly.