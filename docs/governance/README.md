# Data governance

How this project decides what data to trust, change, keep and publish, and who is responsible for it. 

This folder records **decisions and their reasons**. It does not repeat metadata: what each table and column means lives next to the code, in the dbt `schema.yml` files, and is published from there (see [Data management](#5-data-management)).

The framework has five pillars resting on a foundation of people, processes and technology. Each pillar below lists the policies that apply, how they are enforced, and the decisions behind them.

## Foundation: people, processes and technology

**People.** This is a one-person project, so one person holds every accountable role today. The roles are still listed separately, because each one answers a different question when something goes wrong.

| Role | Responsibility | Held by |
|---|---|---|
| Data owner | Accountable for the data assets and approves governance decisions | Pius |
| Data steward | Maintains definitions, tests, reference data and quality thresholds | Pius |
| Data custodian | Runs storage, access and backups (Postgres, ClickHouse, MinIO) | Pius |
| Data consumers | Use the data within these policies | Power BI report viewers, chat agent users |
| Upstream publisher | Publishes the source trip files; this project has no control over them | Citi Bike (Lyft) |

**Processes.** Lasting changes of approach get a [decision record](#decision-log). Every data correction gets an [incident record](#incident-log). Checks run locally before code is committed and in the pipeline before data is published ([0012](decisions/0012-local-checks-instead-of-github-actions.md)).

**Technology.** Postgres (bronze, silver), ClickHouse (gold, marts), MinIO (raw files), dbt, Soda, Elementary, Prefect, and a FastAPI chat agent. No separate catalog tool ([0011](decisions/0011-no-catalog-tool.md)).

## 1. Ownership and accountability

| Policy | How it is enforced | Decisions |
|---|---|---|
| Every governance decision has a named decision-maker, a date and a review trigger | Decision record template | All records |
| Every gold, marts and reference table and column has a description | Pre-commit hook (`scripts/docs/check_docs.py`) blocks commits that leave one undocumented | [0012](decisions/0012-local-checks-instead-of-github-actions.md) |
| Each dataset has an owner, a steward and a classification | `+meta` per layer in `dbt/dbt_project.yml`, shown on every table in the column definitions page | |
| Shared definitions have one owner and are used identically everywhere | Recorded here and repeated in dbt, Power BI and the agent prompt | [0003](decisions/0003-net-flow-sign-convention.md) |

## 2. Data quality

| Policy | How it is enforced | Decisions |
|---|---|---|
| Quality gates stop the pipeline | Soda checks on bronze; dbt tests on every layer; a failure halts the run | [0007](decisions/0007-month-processed-only-after-every-layer.md) |
| Source values must exist in the governed reference data | Soda gate on bronze and dbt `relationships` tests on silver, both reading the reference seeds | [0009](decisions/0009-reference-data-as-dbt-seeds.md) |
| A month counts as processed only after every layer and test passes | The watermark in MinIO is written last | [0007](decisions/0007-month-processed-only-after-every-layer.md) |
| Bad rows are quarantined, not deleted | `silver_trips_rejected`, with a reason per row | [0002](decisions/0002-quarantine-rejected-rows.md) |
| Totals must reconcile across layers | dbt tests `fact_trips_reconciles_with_silver_trips` and `summary_metrics_reconcile` | |
| A repeated load fails instead of duplicating | Unique index on `bronze.trips (_source_file, ride_id)` | [Incident](incidents/2026-10-bronze-duplicate-loads.md) |
| Volume anomalies are detected | Elementary tests and Slack alerts | |
| A source file replaced under the same name is flagged for review, not reprocessed | Daily ETag check against the watermark, with a Slack alert | [0013](decisions/0013-flag-replaced-source-files.md) |
| The station-matching rule is measured | dbt warnings when station names map to several IDs or unresolved rides exceed 1% | [0008](decisions/0008-station-identity-and-matching.md) |

## 3. Data protection and safety

| Policy | How it is enforced | Decisions |
|---|---|---|
| Raw data is immutable and is the recovery point | Parquet in MinIO is never edited; every layer can be rebuilt from it | [0001](decisions/0001-reload-bronze-instead-of-patching.md) |
| Every asset has a classification, and its handling follows it | Classification scheme in the [data register](data_register.md) | [0010](decisions/0010-agent-memory-classification-and-retention.md) |
| Least-privilege access | Separate accounts: `data_engineer`, `data_analyst`, read-only `ai_agent`, `ai_memory` | [0006](decisions/0006-chat-agent-access-and-memory-approval.md) |
| Credentials are restricted | Kept in `.env`, which git ignores | |
| Published material contains no infrastructure details | Checked before publishing | [0005](decisions/0005-publish-definitions-publicly.md) |

There are no database backups by design: everything can be downloaded again from the public sources and rebuilt by the pipeline ([0014](decisions/0014-no-backups-rebuild-from-source.md)).

## 4. Data use and availability

| Policy | How it is enforced | Decisions |
|---|---|---|
| New source data reaches consumers within about a day of publication | Daily poll at 06:00 New York time | [0007](decisions/0007-month-processed-only-after-every-layer.md) |
| AI answers must be grounded in data | The agent may only state numbers from queries that succeeded in the same request | [0006](decisions/0006-chat-agent-access-and-memory-approval.md) |
| Definitions are open to everyone | Column definitions and model catalog are public | [0005](decisions/0005-publish-definitions-publicly.md) |
| Retention follows classification | [Data register](data_register.md) | [0004](decisions/0004-indefinite-retention-for-public-data.md), [0010](decisions/0010-agent-memory-classification-and-retention.md) |

## 5. Data management

**Master data.** Stations are the master entity. `gold.dim_station` is the golden record, with SCD2 history ([0008](decisions/0008-station-identity-and-matching.md)).

**Reference data.** Weather codes, rider types, bike types and city prefixes are governed lookup sets, each held once as a dbt seed in `dbt/seeds/reference/` and read by the dimensions, the dbt tests and the Soda gate ([0009](decisions/0009-reference-data-as-dbt-seeds.md)).

**Metadata.** Written once next to the code and generated into readable pages:

| Metadata | Source of truth | Published as |
|---|---|---|
| Table and column definitions | dbt `schema.yml` files in `dbt/models/` | Column definitions page, dbt docs |
| Owner, steward, classification, retention, refresh | `+meta` per layer in `dbt/dbt_project.yml` | Column definitions page, dbt docs |
| Provenance: publisher, terms of use, update frequency | Source `meta` in `dbt/models/bronze/schema.yml` | Column definitions page (Sources), dbt docs |
| Business glossary | `dbt/models/glossary.md` (dbt docs blocks, reused in column descriptions) | Column definitions page (Glossary) |
| Downstream consumers | `dbt/models/exposures.yml` | dbt docs lineage |
| Lineage and tests | dbt project | dbt docs |
| Power BI tables, measures and relationships | [`docs/powerbi/model-catalog.md`](../powerbi/model-catalog.md) | Power BI model page |
| Data quality and anomalies | dbt tests, Soda checks, Elementary | Elementary report |
| Datasets, classification and retention | [`data_register.md`](data_register.md) | This folder |
| Processed source files | `state/processed.json` in MinIO (the watermark) | |

The pipeline rebuilds these pages after each processing run, and the `docs` service serves them at <http://localhost:8081> ([0012](decisions/0012-local-checks-instead-of-github-actions.md)). The copy on GitHub Pages is out of date while CI is paused.

## Decision log

Decisions are numbered and never rewritten. To change one, write a new record that supersedes it and update the old record's status. To add one, copy [`decisions/TEMPLATE.md`](decisions/TEMPLATE.md) and take the next number.

| # | Decision | Pillar | Status | Date |
|---|---|---|---|---|
| [0001](decisions/0001-reload-bronze-instead-of-patching.md) | Reload bronze from raw files instead of patching rows | Protection | Accepted | 2026-10-20 |
| [0002](decisions/0002-quarantine-rejected-rows.md) | Quarantine rejected rows instead of deleting them | Quality | Accepted | Recorded 2026-12-01 |
| [0003](decisions/0003-net-flow-sign-convention.md) | Net flow is departures minus arrivals; positive means a station loses bikes | Ownership | Accepted | Recorded 2026-12-01 |
| [0004](decisions/0004-indefinite-retention-for-public-data.md) | Keep trip data indefinitely while it stays public and free of personal data | Use | Accepted | Recorded 2026-12-01 |
| [0005](decisions/0005-publish-definitions-publicly.md) | Publish definitions and measure formulas publicly, without infrastructure details | Use | Accepted | 2026-11-05 |
| [0006](decisions/0006-chat-agent-access-and-memory-approval.md) | Chat agent reads only gold and marts; memory needs human approval | Protection | Accepted | 2026-10-31 |
| [0007](decisions/0007-month-processed-only-after-every-layer.md) | Poll daily; a month is processed only after every layer passes | Quality | Accepted | 2026-10-20 |
| [0008](decisions/0008-station-identity-and-matching.md) | Station identity: one golden record, backfill IDs only when unambiguous | Management | Accepted | Recorded 2026-12-01 |
| [0009](decisions/0009-reference-data-as-dbt-seeds.md) | Hold reference data as tested dbt seeds | Management | Accepted | 2026-12-01 |
| [0010](decisions/0010-agent-memory-classification-and-retention.md) | Classify agent memory as confidential and limit its retention | Protection | Accepted | 2026-12-01 |
| [0011](decisions/0011-no-catalog-tool.md) | No catalog tool; generate documentation pages instead | Management | Accepted | 2026-12-01 |
| [0012](decisions/0012-local-checks-instead-of-github-actions.md) | Run checks and build docs locally instead of on GitHub Actions | Foundation | Accepted | 2026-12-01 |
| [0013](decisions/0013-flag-replaced-source-files.md) | Flag source files replaced under the same name; don't reprocess them automatically | Quality | Accepted | 2026-12-01 |
| [0014](decisions/0014-no-backups-rebuild-from-source.md) | No database backups; rebuild from the public source instead | Protection | Accepted | 2026-12-01 |
| [0015](decisions/0015-demand-forecasting-design.md) | Demand forecasting: targets, horizon, evaluation and promotion | Use | Accepted | 2026-12-06 |

## Incident log

| Date | Incident | Data affected | Status |
|---|---|---|---|
| 2026-10-20 | [Duplicate loads in bronze](incidents/2026-10-bronze-duplicate-loads.md) | `bronze.trips`, `bronze.bronze_trips` | Resolved |

## Review

Review this folder when the data sources, storage or consumers change, and at least every six months. Each decision lists its own review trigger.
