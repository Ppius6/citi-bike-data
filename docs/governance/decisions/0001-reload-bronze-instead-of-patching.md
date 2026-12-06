# 0001: Reload bronze from raw files instead of patching rows

- Status: Accepted
- Date: 2026-10-20
- Decided by: Pius (data owner)
- Review: if raw files stop being immutable, or bronze grows too large to reload in one run

## Context

Duplicate loads left `bronze.trips` with 17,884,881 rows, of which only 5,314,999 were distinct rides ([incident](../incidents/2026-10-bronze-duplicate-loads.md)). About 12.6 million rows had to go.

The first attempt, a `DELETE` that kept one row per `(_source_file, ride_id)`, ran for a long time in a single transaction. It would also have left us trusting a table that had already been wrong.

## Decision

Truncate `bronze.trips` and reload it from the Parquet files in MinIO, using the fixed loader. Then rebuild the dbt model `bronze_trips` and verify the counts.

## Alternatives considered

- **Delete duplicates in place:** slow at this volume, holds a long transaction, and the result is only as good as the deduplication query.
- **Drop and recreate every container and volume:** also works, but throws away state that has nothing to do with the problem (Prefect history, ClickHouse marts, the MinIO files themselves) and forces a full re-download.

## Consequences

- The raw Parquet files in MinIO are the recovery point for bronze, so they must stay immutable. This is now policy 1 in the [governance README](../README.md).
- Reloading is only safe because the loader is idempotent, so the loader fix had to land before the reload.
- Verification is part of the procedure: total rows must equal distinct `(_source_file, ride_id)` pairs, and `bronze.bronze_trips` must match `bronze.trips`. Both were 5,314,999 after the reload.
