# Data register

Datasets held by this project, their classification and retention. Retention follows classification. The reasons behind these choices are in the [decision log](README.md#decision-log).

## Classification scheme

| Level | Meaning | Handling |
|---|---|---|
| Public | Safe to publish openly | May be published; no access restrictions on copies |
| Internal | For running the project only | Not published; access limited to project accounts |
| Confidential | Could contain personal or sensitive content | Separate account, limited retention, never published |
| Restricted | Credentials and secrets | Never committed, logged or shared |

## Register

| Dataset or asset | Classification | Retention | Rationale |
|---|---|---|---|
| Raw Parquet files in MinIO (`bronze/`) | Public | Indefinite | Public source data, no personal data; recovery point for every layer ([0001](decisions/0001-reload-bronze-instead-of-patching.md)) |
| `bronze.trips` | Public | Indefinite | Public data, no personal data ([0004](decisions/0004-indefinite-retention-for-public-data.md)) |
| `silver.silver_trips` | Public | Indefinite | Public data, no personal data ([0004](decisions/0004-indefinite-retention-for-public-data.md)) |
| `silver.silver_trips_rejected` | Public | Indefinite | Audit trail of rejected rows ([0002](decisions/0002-quarantine-rejected-rows.md)) |
| `gold.*`, `marts.*` | Public | Rebuilt each run | Derived entirely from the layers above |
| Reference data (`reference.*` seeds) | Public | Version-controlled in git | Governed lookup lists ([0009](decisions/0009-reference-data-as-dbt-seeds.md)) |
| Weather data (`bronze.weather` and downstream) | Public | Indefinite | Public Open-Meteo history |
| Published documentation pages | Public | Current version | Generated from the code ([0005](decisions/0005-publish-definitions-publicly.md)) |
| Pipeline watermark `state/processed.json` | Internal | Indefinite | Record of fully processed source files ([0007](decisions/0007-month-processed-only-after-every-layer.md)) |
| Prefect run history, Elementary results, service logs | Internal | Tool defaults | Operational records |
| `agent.memory` | Confidential | 12 months; removed earlier when its schema version is outdated | Stores free text typed by users ([0010](decisions/0010-agent-memory-classification-and-retention.md)) |
| Agent feedback candidates (API memory only) | Confidential | 15 minutes | Discarded unless a user approves them ([0006](decisions/0006-chat-agent-access-and-memory-approval.md)) |
| `.env` (passwords, API keys) | Restricted | Until rotated | Ignored by git; never published |
| MLflow tracking database (Postgres `mlflow`) | Internal | Indefinite | Run history, params and metrics: the evidence behind each promotion decision ([0015](decisions/0015-demand-forecasting-design.md)) |
| MLflow artifacts (MinIO bucket `mlflow`) | Internal | Indefinite | Backtest results, dbt manifests and later model files ([0015](decisions/0015-demand-forecasting-design.md)) |

## Future trigger for review

If this pipeline is extended to include any of the following, classification and retention must be revisited and limits enforced before the data is loaded:

- User identity or demographic data
- Payment or subscription data
- Location data linked to identifiable individuals
- Any data subject to GDPR, CCPA, or equivalent regulation
