# Citi Bike Data Pipeline

Ingests Citi Bike trip data from S3 and hourly weather from Open-Meteo, then transforms it through bronze, silver, gold and marts layers. MinIO is the landing zone, Postgres holds bronze and silver, and ClickHouse holds gold and marts. Prefect runs the pipeline on Docker Compose, and a chat agent answers questions about the data in plain English. See [Key Design Decisions](#key-design-decisions) for why bronze is Postgres rather than ClickHouse reading Parquet directly.

---

## Architecture

![Architecture](docs/images/main-architecture.png)

---

## Stack

| Layer | Tool | Role |
|---|---|---|
| Source | Citi Bike S3 & Open-Meteo | Public trip data (monthly zips) and historical weather API |
| Data Lake | MinIO | Local S3-compatible object storage |
| Operational DB | Postgres 16 | Bronze + silver layers, snapshots |
| Warehouse | ClickHouse 24.3 | Gold and marts layers, columnar analytical queries |
| Transformation | dbt (postgres + clickhouse) | Bronze → silver → gold → marts models |
| Orchestration | Prefect 3 | Daily check for new monthly files, task retries, UI |
| Data Catalog | dbt docs + generated pages | Model docs, lineage, column definitions, glossary and source provenance, served locally at <http://localhost:8081> |
| Observability | Soda, dbt tests, Elementary | Soda checks bronze on landing, dbt tests check every layer, and Elementary tracks volume anomalies and run history |
| Reporting | Power BI | Import-mode report on gold and marts, documented by the column definitions and the measures catalog on the docs site |
| Chat Agent | FastAPI + DeepSeek + sentence-transformers | Tool-calling agent that writes read-only SQL against gold and marts, with optional memory of user-approved examples |
| Chat UI | React + Vite + TypeScript | Chat frontend, served via nginx |
| Containerisation | Docker Compose | Full stack, single command startup |
| Governance | Decision log, data register, dbt metadata | Policies, decisions and incidents in [`docs/governance/`](docs/governance/README.md) |

---

## Prerequisites

- Docker (Docker Desktop or OrbStack)
- Python 3.12+ and [uv](https://docs.astral.sh/uv/)
- Node.js 22+ (only for frontend development outside Docker)
- An LLM API key for the chat agent (DeepSeek by default, any OpenAI-compatible provider works)

---

## Quickstart

**1. Configure the environment**

```bash
git clone <repo>
cd citi-bike-data
cp .env.example .env
# Fill in the values in .env
```

`.env.example` lists every variable the stack needs: Postgres, MinIO and ClickHouse credentials, plus the LLM API key. Real secrets belong only in `.env`.

**2. Start the stack**

```bash
docker compose up -d
```

- MinIO console: <http://localhost:9001>
- Prefect UI: <http://localhost:4200>
- Postgres: localhost:5432
- ClickHouse: localhost:8123 (HTTP), localhost:9009 (native)
- Chat UI: <http://localhost:3000>
- Docs site: <http://localhost:8081> (filled in by the first pipeline run)

**3. Run the pipeline**

Register the deployment once, then trigger a run:

```bash
prefect deploy --all
prefect deployment run 'citibike_pipeline/citibike-monthly'
```

Watch progress in the Prefect UI or with `docker compose logs -f prefect-worker`. On its own, the pipeline runs every day at 06:00 New York time and only does real work when Citi Bike has published a new monthly file (see [Orchestration](#orchestration)). The deployment keeps its original name, `citibike-monthly`.

**4. Browse the data catalog**

The `docs` service serves the documentation site at **<http://localhost:8081>**. The pipeline rebuilds it after every run that processes new data:

- `/`: dbt docs (models, tests, lineage)
- `/columns/`: column definitions for gold and marts, with each table's owner and classification, a business glossary and the data sources with their terms of use
- `/model/`: the Power BI model catalog (tables, measures, relationships), rendered from `docs/powerbi/model-catalog.md`
- `/elementary/`: the Elementary report

To rebuild it without waiting for new data, for example after editing a description:

```bash
docker compose exec -w /app prefect-worker python -m scripts.docs.build_site
```

A copy was previously published to GitHub Pages by CI. CI is paused ([decision 0012](docs/governance/decisions/0012-local-checks-instead-of-github-actions.md)), so that copy is out of date.

Governance decisions, data policies, roles and incident records are kept in [`docs/governance/`](docs/governance/README.md).

When running dbt from your host, the ClickHouse target defaults to the hostname `clickhouse`, which only resolves inside Docker. From your own shell, set `CLICKHOUSE_HOST=localhost`.

---

## Data Layers

### Bronze

Raw trip data loaded from MinIO Parquet files into Postgres with no transformations, plus two metadata columns: `_source_file` and `_ingested_at`.

### Silver

`int_trips_cleaned` is the single incremental scan over bronze. Cleaning, deduplication and quarantine flagging all happen there. `silver_trips` and `silver_trips_rejected` are views that split its output on `rejection_reason`. Hourly weather goes straight into `silver_weather`.

- Duplicates removed on `ride_id`.
- Timestamps converted from UTC to `America/New_York`.
- `ride_duration_minutes` computed.
- Empty station names and IDs become `NULL`. A missing `station_id` is backfilled from the station's name when that name maps to exactly one ID elsewhere in the data.
- Invalid rides go to `silver_trips_rejected` with a reason instead of being dropped: a duration of zero or less, a duration of 24 hours (1,440 minutes) or more, or missing start coordinates.

### Gold (star schema)

Dimensional model in ClickHouse.

| Model | Rows | Description |
|---|---|---|
| `dim_date` | ~2,130 | Date spine from 2021-01-01 to latest data, `date_key` as `YYYYMMDD` `UInt32` |
| `dim_station` | 979 | Stations with SCD Type 2 history, `station_key` unique per version. `city` (Jersey City, Hoboken, New York City, Unknown) comes from the station ID format; the ID prefixes are reference data |
| `dim_rider_type` | 2 | Member / casual, from the `rider_types` seed |
| `dim_bike_type` | 3 | Electric / classic / docked, from the `bike_types` seed |
| `dim_weather_code` | 28 | WMO weather codes and groups, from the `weather_codes` seed |
| `fact_trips` | ~5.41M | One row per ride, FK to all dimensions, with hourly weather and `ride_distance_km`. `ORDER BY (date_key, start_station_key)`. Rides with no resolvable station (~0.3%) are excluded |

Reference data (rider types, bike types, weather codes and city prefixes) is held once as dbt seeds in `dbt/seeds/reference/` and read by the dimensions, the dbt tests and the Soda checks ([decision 0009](docs/governance/decisions/0009-reference-data-as-dbt-seeds.md)).

### Marts

Pre-aggregated tables built from gold, in their own ClickHouse schema (`marts`). They are rebuilt whenever a new monthly file is processed, so they describe history, not live station status.

| Model | Rows | Grain and purpose |
|---|---|---|
| `daily_ride_summary` | ~55K | Date × rider type × bike type × weather × daylight. A refreshable materialized view for cheap system-wide counts and averages |
| `mart_station_flow` | ~2.5M | Station × date × hour. Departures, arrivals, net flow, round-trip share, distance and rider/bike mix. Only hours with activity have rows |
| `mart_demand_patterns` | ~117K | Station × day of week × hour. Typical departures and arrivals with p05/p95 bands and a `sample_size`. Quiet hours count as 0, keyed by `station_id` so a station's SCD2 versions share one baseline |
| `mart_city_flow` | ~435 | Start city × end city × month. Ride counts, average duration and distance, including Jersey City ↔ Hoboken crossings |

---

## dbt Tests

Data tests run on every layer:

- `relationships` tests from every `fact_trips` foreign key to its dimension, and from silver's rider and bike types to the reference seeds.
- A duplicate check on bronze: each `(_source_file, ride_id)` pair must appear once.
- Reconciliation tests: `fact_trips` against `silver_trips` (any gap beyond the known rides without a resolvable station fails), and the summary marts' sums and counts against the facts.
- Two warning-level tests that measure the station-matching rule: station names that map to several IDs, and unresolved rides above 1%.

The pipeline runs them all. To run them by hand:

```bash
# Postgres layers (bronze + silver)
docker compose exec -w /app/dbt prefect-worker dbt test --profiles-dir . --target dev --select bronze_trips int_trips_cleaned silver_trips silver_trips_rejected bronze_weather int_weather_cleaned silver_weather

# ClickHouse layers (gold + marts)
docker compose exec -w /app/dbt prefect-worker dbt test --profiles-dir . --target clickhouse --select gold.* marts.* fact_trips_reconciles_with_silver_trips summary_metrics_reconcile
```

---

## Data Quality and Observability

- **Soda** checks `bronze.trips` right after the raw data loads and before any dbt model runs. Checks are in `scripts/quality/checks.yml`; the valid rider and bike types are read from the reference seeds, so a new code stops the pipeline.
- **dbt tests** run on every layer (see [dbt Tests](#dbt-tests)). Postgres layers run under the `dev` target and ClickHouse layers under `clickhouse`.
- **Elementary** monitors anomalies and records pipeline run history.
- **Replaced source files** are flagged: each processed file's S3 ETag is recorded, and a file Citi Bike replaces under the same name triggers a Slack alert for review instead of silent reprocessing ([decision 0013](docs/governance/decisions/0013-flag-replaced-source-files.md)).

### Local checks before each commit

CI is paused ([decision 0012](docs/governance/decisions/0012-local-checks-instead-of-github-actions.md)), so a pre-commit hook runs the checks on your machine instead. It blocks a commit when Python fails ruff, when a gold, marts or reference table or column has no description, or when a link in the README or `docs/` points to a missing file. Install it once:

```bash
uv sync
uv run pre-commit install
```

Run the unit tests with `uv run pytest -q tests` (pipeline) and `cd agent/backend && ../../.venv/bin/python -m pytest -q tests` (chat agent).

---

## Orchestration

Citi Bike publishes each month's file on a varying day, usually between the 3rd and 9th of the next month. The pipeline therefore runs every day at 06:00 New York time and exits within seconds unless there is a new file to process ([decision 0007](docs/governance/decisions/0007-month-processed-only-after-every-layer.md)). A file counts as processed only when it is written to a watermark in MinIO, which happens after every layer and test has passed. A failed run leaves the watermark unchanged, so the next day's run retries the whole pipeline. Only one run can execute at a time.

```
Task execution order:
1.  check_replaced_files   flag source files replaced under the same name (ETag check)
2.  find_pending_files     compare the S3 listing with the watermark; stop here if nothing is new
3.  ingest                 download + convert to Parquet → MinIO
4.  bronze_load            MinIO → Postgres bronze.trips (COPY)
5.  weather_ingest         Open-Meteo API → Postgres
6.  quality_check          Soda checks on bronze.trips
7.  dbt_deps / dbt_seed    install dbt packages; load reference data into Postgres and ClickHouse
8.  dbt_bronze             bronze.trips → bronze.bronze_trips
9.  dbt_silver             bronze_trips → silver.int_trips_cleaned / silver_trips / silver_trips_rejected
10. dbt_elementary         Elementary monitoring models
11. dbt_snapshot           silver_trips → snapshots.station_snapshot (SCD Type 2)
12. dbt_gold               silver → ClickHouse gold and marts layers, then refresh the serving view
13. dbt_test (x2)          tests on bronze + silver, then on gold + marts
14. mark_files_processed   write the processed files and their ETags to the watermark
15. build_docs_site        rebuild dbt docs, column definitions and the Power BI model page
16. elementary_report      regenerate Elementary's anomaly/observability report
```

Each task retries automatically, and a failure stops the flow before any downstream layer is built on bad data. After the gold and marts build, a refresh step runs `SYSTEM REFRESH VIEW` on `marts.daily_ride_summary`.

![Completed pipeline run in the Prefect UI](docs/images/pipeline2.png)

---

## Chat Agent

A chat UI for asking questions about the data in plain English, such as "What was the average ride duration for casual riders versus members?" A tool-calling agent writes and runs the SQL. Dark theme by default, with a light-mode toggle saved to `localStorage`.

| Light | Dark |
|---|---|
| ![Chat agent, light theme](docs/images/agent.png) | ![Chat agent, dark theme](docs/images/agent-2.png) |

### Architecture

![Architecture](docs/images/ai-agent-architecture.png)

**How it works:**

1. **Schema:** the backend refreshes gold/marts columns, enum values and fact-table coverage every five minutes. It builds the prompt per request and supplies the current New York date for relative date questions.
2. **Query loop:** the model calls a SQL tool that returns structured results. SQLGlot validates SELECT syntax, table sources and functions; ClickHouse independently enforces read permissions and resource limits. The loop caps tool calls and request time, and returns call/token/latency metrics.
3. **Analytics:** mart selection, SCD2 joins, quiet-hour handling and sum/count formulas for combining averages are defined in [`system_instructions.md`](agent/backend/prompts/system_instructions.md).
4. **Memory:** eligible standalone answers offer **Yes/No** feedback. Only approved examples with a matching schema version and sufficient similarity are retrieved. Approved examples are kept for 12 months (a ClickHouse TTL), and examples from an outdated schema are deleted when the schema changes ([decision 0010](docs/governance/decisions/0010-agent-memory-classification-and-retention.md)). Memory uses a separate database account and a locally cached embedding model; chat works when memory is disabled.
5. **Verification:** unit/API tests and eight analytical fixture cases run locally with pytest. The native ClickHouse 24.3 integration tests ran in CI, which is paused, so they now need a disposable ClickHouse container (see the agent improvements doc). The dbt reconciliation test checks that summary sums/counts agree with the facts.

See [Agent reliability changes](docs/agent-improvements.md) for each change, limits, evaluation commands and the migration steps for existing Docker volumes.

**Run standalone (CLI, no Docker):**

```bash
cd agent/backend
pip install -r requirements.txt
python main.py
```

`requirements.txt` is generated by `uv export`

**Run with Docker Compose:** `docker compose up -d` builds `agent-api` from `agent/backend/` and `web` from `agent/frontend/`. The UI is at <http://localhost:3000>, with nginx proxying `/api/*` to `agent-api`. The system prompt is baked into the image, so rebuild after editing it:

```bash
docker compose up -d --build agent-api
```

---

## Database Connections

Use the read-only `data_analyst` role for exploration. Use `data_engineer` only when you need to write.

**Postgres (bronze + silver)**

| Field | Value |
|---|---|
| Host | localhost |
| Port | 5432 |
| Database | citi-bike |
| User | `data_analyst` (read-only) or `data_engineer` |
| Password | `ANALYST_PASSWORD` or `DB_PASSWORD` from `.env` |

**ClickHouse (gold + marts)**

| Field | Value |
|---|---|
| Host | localhost |
| Port | 9009 |
| Database | gold (or marts) |
| User | `data_analyst` (read-only) or `data_engineer` |
| Password | `ANALYST_PASSWORD` or `CLICKHOUSE_ENGINEER_PASSWORD` from `.env` |

---

## Data Governance

Governance is documented in [`docs/governance/`](docs/governance/README.md), organised by the five pillars of ownership, quality, protection, use and management:

- **Decision log:** numbered records of each governance decision, with its context, alternatives and consequences, from reloading bronze after an incident to the agent's memory retention.
- **Data register:** every dataset with its classification (public, internal, confidential, restricted) and retention.
- **Incident records:** detection, impact, root cause, resolution and prevention for data corrections.

Metadata stays next to the code: owner, steward and classification as dbt `meta`, source provenance on the dbt sources, a business glossary in `dbt/models/glossary.md`, and reference data as seeds. The docs site publishes all of it.

---

## Key Design Decisions

- Idempotency is maintained as every layer checks before writing, so a re-run is safe and already-processed files are skipped.

- Bronze is immutable, silver replays from bronze, and gold and marts replay from silver. You can fix a bug at any layer and replay without re-ingesting from source. Empty fields in source CSVs become `NULL` at ingestion (`pd.read_csv(..., keep_default_na=False, na_values=[""])` in `ingest.py`). The source files do not reliably tell empty strings from missing values, and this setting avoids pandas turning real values like "NA" into nulls.

- We assume that station(s) could change. We therefore design to keep the full history. `fact_trips` resolves each ride to the station version that was current at ride time with a ClickHouse `ASOF JOIN` on `valid_from`/`valid_to`. `station_key` is unique per version, taken from `dbt_scd_id`, which is what makes the point-in-time join work. Marts that need one row per physical station key on `station_id` instead.

- Gold models read Postgres silver through ClickHouse's PostgreSQL engine, so no data is copied. Only gold and marts are stored in ClickHouse.

- The bronze layer is Postgres and not Parquet on MinIO. ClickHouse can query S3-compatible storage directly, so the extra Postgres hop needs a reason. dbt incremental models need `MERGE`/upsert on `ride_id`, Soda runs row-level SQL assertions against a real table, and reloading a corrected file means updating rows in place. Object storage suits gold, where the shape is fixed and writes are append-mostly. It doesn't suit bronze, where the job is DML.