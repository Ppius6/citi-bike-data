# Incident: duplicate loads in bronze

- Status: Resolved
- Detected: 2026-10-20
- Resolved: 2026-10-20
- Owner: Pius
- Severity: Medium. Wrong data in bronze; no published figure was affected.

## Summary

Four monthly files had been loaded into `bronze.trips` more than once. Three were loaded about 56 times each because of a loader bug. The fourth was loaded twice, probably by two overlapping runs. Silver deduplicates rides, so gold, the marts, the Power BI report and the chat agent were never wrong.

## Detection

While checking what a pipeline rerun would do, a comparison of total rows against distinct ride IDs per source file showed four files with extra rows.

| Source file | Rows | Distinct rides | Extra rows |
|---|---|---|---|
| JC-202510-citibike-tripdata.csv | 5,835,480 | 104,205 | 5,731,275 |
| JC-202601-citibike-tripdata.csv | 2,242,464 | 40,044 | 2,202,420 |
| JC-202604-citibike-tripdata.csv | 4,607,232 | 82,272 | 4,524,960 |
| JC-202608-citibike-tripdata.csv | 222,454 | 111,227 | 111,227 |

In total the table held 17,884,881 rows for 5,314,999 rides.

## Impact

- **Affected:** `bronze.trips` and the dbt copy `bronze.bronze_trips`. Bronze row counts were wrong, and storage and load times were inflated.
- **Not affected:** `silver_trips` deduplicates by `ride_id` (October 2025 had 104,439 rows and 104,439 distinct rides), so gold, the marts, Power BI and the chat agent showed correct figures.

## Root cause

1. **Loader name mismatch.** To decide whether a file was already loaded, the loader compared the MinIO key without `.parquet` against `_source_file`, which stores the name of the CSV inside the zip. Files named `X.csv.zip` produced `X.csv`, which matched by coincidence. Files named `X.zip` produced `X`, which never matched `X.csv`, so those three files were loaded again on every pipeline run.
2. **Overlapping runs (probable).** `JC-202608` follows the working naming pattern but was loaded exactly twice, in one ingest batch. The likely cause is two runs reading the "already loaded" list before either committed. Not confirmed.

## Resolution

1. Fixed the loader: both sides now drop `.parquet` and `.csv` before comparing, so both naming patterns match.
2. Truncated `bronze.trips` and reloaded from the immutable Parquet in MinIO ([decision 0001](../decisions/0001-reload-bronze-instead-of-patching.md)), then rebuilt `bronze_trips`.
3. Verified: total rows and distinct `(_source_file, ride_id)` pairs were both 5,314,999, and `bronze.bronze_trips` matched.

## Prevention

| Control | Effect |
|---|---|
| Unique index `trips_source_file_ride_id_key` on `(_source_file, ride_id)` | A repeated load now fails with an error instead of duplicating rows. Created on the live database and added to `infra/postgres/init.sh` for new ones |
| Prefect concurrency limit of 1 | Two scheduled or manual pipeline runs can no longer load at the same time |
| Watermark gate ([decision 0007](../decisions/0007-month-processed-only-after-every-layer.md)) | Full reprocessing happens only when a month is new or a previous run failed |

## Follow-ups

- [x] Detect source files that the publisher replaces under the same name: daily ETag check, flagged for review ([0013](../decisions/0013-flag-replaced-source-files.md)). Done 2026-12-01.
- [x] Add a dbt test on bronze that fails on repeated `(_source_file, ride_id)` pairs, so the database index is not the only check (`unique_combination_of_columns` on `bronze_trips`). Done 2026-12-01.

## Lessons

- A check that "works" can do so by coincidence. The loader was correct only for the naming pattern it was tested with.
- Keeping raw files immutable made the fix a reload, not a reconstruction.
- Deduplication in silver contained the damage, which is why the layered design matters.
