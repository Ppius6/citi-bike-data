# 0007: Poll daily; a month is processed only after every layer passes

- Status: Accepted
- Date: 2026-10-20
- Decided by: Pius (data owner)
- Review: if the publisher's schedule or file naming changes

## Context

Citi Bike publishes each month's file on a varying day, between the 3rd and 9th of the following month over the last year, and with inconsistent names (`.csv.zip` and `.zip`). The pipeline used to run on the 1st, before data existed, so each month arrived a month late.

A simple "is the file in MinIO?" check was considered as the trigger, but it marks a month done as soon as ingest succeeds. If a later step failed, the month would never be retried and downstream layers would silently miss it.

## Decision

- The pipeline runs daily at 06:00 New York time and exits within seconds when there is nothing new.
- A source file counts as processed only when it is listed in the watermark, `state/processed.json` in MinIO. The watermark is written after every layer and test has passed.
- Any failure leaves the watermark unchanged, so the next daily run retries the whole pipeline. Every step is idempotent, so retries are safe.
- Only one pipeline run can execute at a time (Prefect concurrency limit of 1).

## Alternatives considered

- **Fixed monthly schedule:** misses or delays months because the release day varies.
- **Gate on the file's presence in MinIO:** a partial failure leaves a month permanently half-processed.

## Consequences

- New data reaches reports within about a day of publication.
- The watermark is a record of what was fully processed, and it must be kept with the MinIO data.
- A file that the publisher replaces under the same name is not reprocessed by the watermark; it is flagged for review instead ([0013](0013-flag-replaced-source-files.md)).
