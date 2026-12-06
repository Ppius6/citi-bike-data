# 0014: No database backups; rebuild from the public source instead

- Status: Accepted
- Date: 2026-12-01
- Decided by: Pius (data owner)
- Review: if the project stores data that can't be downloaded again, or the source stops publishing history

## Context

Nothing in Postgres, ClickHouse or MinIO is backed up, and MinIO runs on the same machine, so a disk failure would lose all of it. Backups were considered.

Every trip and weather record comes from public sources that keep their full history online: the Citi Bike trip files and the Open-Meteo weather archive. All transformations are code in git, which is also pushed to GitHub.

## Decision

Don't back up the databases or MinIO. Recovery is a rebuild: start the stack, empty the watermark and let the pipeline download and process everything again.

## Alternatives considered

- **Nightly backups to MinIO and an off-machine copy:** protects against loss, but adds storage, scheduling and restore testing to protect data that can be downloaded again.

## Consequences

- Recovery takes as long as a full pipeline run, not a restore.
- Recovery depends on the publishers keeping their history online. If Citi Bike removed old files, that history couldn't be rebuilt.
- A few things can't be rebuilt and would be lost: approved chat agent memory examples, Prefect run history and Elementary's history. All of them are small, and none affects published figures.
- Code, documentation and governance records are in git, which is pushed to GitHub, so they are already stored off the machine.
