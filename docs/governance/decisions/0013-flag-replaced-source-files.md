# 0013: Flag source files replaced under the same name; don't reprocess them automatically

- Status: Accepted
- Date: 2026-12-01
- Decided by: Pius (data owner)
- Review: if the publisher starts replacing files regularly

## Context

The pipeline decides what to process by file name. If Citi Bike replaced a published month with a corrected file under the same name, the pipeline would never notice: the name is already in the watermark, the Parquet already exists in MinIO and the rows are already in bronze. This was an open follow-up from the [2026-10 incident](../incidents/2026-10-bronze-duplicate-loads.md).

S3 gives every file an ETag, a fingerprint that changes when the contents change.

## Decision

1. When a file is marked processed, its ETag is recorded in the watermark (`state/processed.json`, under `etags`).
2. Every daily run first compares the recorded ETags with the current listing (`check_replaced_files` task).
3. A changed ETag is **flagged, not reprocessed**: the run logs a warning and sends a Slack alert, then continues.
4. Reprocessing a replaced file is a correction, so it is done by hand after review:
   1. Compare the new file with the old one and decide whether to accept it. Record the outcome as an incident.
   2. Delete the file's Parquet from MinIO and its rows from `bronze.trips` (`WHERE _source_file = '<csv name>'`).
   3. Remove the file from `files` in the watermark.
   4. Let the next daily run process it again.

## Alternatives considered

- **Reprocess automatically:** silently changes historical figures in reports with no review. A replaced file could also be a mistake by the publisher.
- **Ignore replacements:** corrections from the publisher would never reach the reports.

## Consequences

- Historical figures change only through a reviewed and recorded correction.
- Files processed before this change have no recorded ETag yet; they get one the next time a month is processed, and are only checked from then on.
- The check needs one extra request to the S3 listing per day.
