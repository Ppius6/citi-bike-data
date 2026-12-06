import logging
import subprocess
from pathlib import Path

from prefect import flow, task, get_run_logger
from prefect.blocks.notifications import SlackWebhook

from scripts.ingestion.ingest import Downloader
from scripts.storage.minio_client import MinIOClient
from scripts.config.config import Config
from scripts.pipeline import run_ingest, run_bronze_load
from scripts.ingestion.weather import run_weather_ingest
from scripts.quality.validator import reference_value_checks, run_quality_checks

# Absolute path to the dbt project
DBT_PROJECT_DIR = Path(__file__).resolve().parent.parent.parent / "dbt"

# MinIO object recording which source files have been through every layer
PROCESSED_STATE_KEY = "state/processed.json"


def run_dbt(command: str) -> bool:
    """
    Run a dbt command as a subprocess.

    Returns:
        bool: True if successful, False otherwise.
    """
    logger = get_run_logger()
    full_command = f"dbt {command} --profiles-dir ."

    logger.info(f"Running: {full_command}")

    result = subprocess.run(
        full_command,
        shell=True,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    if result.stdout:
        logger.info(result.stdout)
    if result.stderr:
        logger.warning(result.stderr)

    if result.returncode != 0:
        logger.error(f"dbt command failed: {full_command}")
        return False

    return True


@task(
    name="find_pending_files",
    description="List Citi Bike source files not yet fully processed, per the MinIO watermark",
    retries=2,
    retry_delay_seconds=60,
)
def find_pending_files_task(config: Config) -> list[str]:
    source_files = Downloader(config.source, config.pipeline).get_file_list()
    if not source_files:
        raise RuntimeError(
            "Source listing is empty - check source.start_from and the S3 listing."
        )
    state = MinIOClient(config.minio).read_json(PROCESSED_STATE_KEY) or {}
    processed = set(state.get("files", []))
    return [f for f in source_files if f not in processed]


@task(
    name="mark_files_processed",
    description="Record files as fully processed, only called after every layer and test passed",
    retries=2,
    retry_delay_seconds=30,
)
def mark_files_processed_task(config: Config, files: list[str]) -> None:
    minio = MinIOClient(config.minio)
    state = minio.read_json(PROCESSED_STATE_KEY) or {}
    processed = sorted(set(state.get("files", [])) | set(files))
    # Record each file's ETag as processed, so a later replacement under the
    # same name can be detected. Files processed before ETags were tracked
    # get their current ETag the next time this runs.
    current = Downloader(config.source, config.pipeline).get_file_etags()
    etags = state.get("etags", {})
    for name in processed:
        if name in files or name not in etags:
            if name in current:
                etags[name] = current[name]
    minio.write_json(PROCESSED_STATE_KEY, {"files": processed, "etags": etags})


@task(
    name="check_replaced_files",
    description="Alert when a processed source file was replaced under the same name (ETag changed)",
    retries=2,
    retry_delay_seconds=60,
)
def check_replaced_files_task(config: Config) -> list[str]:
    """
    Flag, but never reprocess, source files whose contents changed after they
    were processed. Replacing published data is a correction that needs a
    human decision (see docs/governance/decisions/0013-flag-replaced-source-files.md).
    """
    logger = get_run_logger()
    state = MinIOClient(config.minio).read_json(PROCESSED_STATE_KEY) or {}
    recorded = state.get("etags", {})
    current = Downloader(config.source, config.pipeline).get_file_etags()
    replaced = sorted(
        name for name, etag in recorded.items()
        if name in current and current[name] != etag
    )
    if replaced:
        message = (
            f"Citi Bike replaced {len(replaced)} already-processed file(s): {replaced}. "
            "Not reprocessed automatically; see decision 0013 for the procedure."
        )
        logger.warning(message)
        notify_slack(message)
    return replaced


@task(
    name="ingest",
    description="Download source files from Citi Bike S3, convert to Parquet, land in MinIO",
    retries=3,
    retry_delay_seconds=60,
)
def ingest_task(config: Config) -> bool:
    logger = get_run_logger()
    logger.info("Starting ingest phase.")
    success = run_ingest(config)
    if not success:
        raise RuntimeError("Ingest phase failed.")
    return success


@task(
    name="bronze_load",
    description="Load Parquet files from MinIO into Postgres bronze.trips",
    retries=2,
    retry_delay_seconds=30,
)
def bronze_load_task(config: Config) -> bool:
    logger = get_run_logger()
    logger.info("Starting bronze load phase.")
    success = run_bronze_load(config)
    if not success:
        raise RuntimeError("Bronze load phase failed.")
    return success

@task(
    name="Ingest Weather Data",
    description="Fetch historical weather from Open-Meteo and load to silver_weather",
    retries=2,
    retry_delay_seconds=30,
)
def weather_ingest_task(config: Config):
    if not run_weather_ingest(config):
        raise RuntimeError("Weather ingest phase failed.")


@task(
    name="quality_check_bronze",
    description="Run Soda Core quality checks on bronze.trips",
    retries=1,
    retry_delay_seconds=30,
)
def quality_check_task(config: Config) -> bool:
    logger = get_run_logger()
    logger.info("Running quality checks on bronze.trips.")

    checks_path = (
        Path(__file__).resolve().parent.parent.parent
        / "scripts"
        / "quality"
        / "checks.yml"
    )

    connection_config = {
        "host": config.postgres.host,
        "port": config.postgres.port,
        "user": config.postgres.user,
        "password": config.postgres.password,
        "database": config.postgres.name,
    }

    success = run_quality_checks(
        "bronze", checks_path, connection_config, reference_value_checks()
    )

    if not success:
        raise RuntimeError("Quality checks failed — pipeline halted.")
    return success


@task(
    name="dbt_deps",
    description="Clean and install dbt dependencies to prevent package collisions",
    retries=1,
    retry_delay_seconds=30,
)
def dbt_deps_task() -> bool:
    logger = get_run_logger()
    logger.info("Running dbt clean and dbt deps.")
    # Run clean first to avoid macro collisions during package updates
    success_clean = run_dbt("clean")
    if not success_clean:
        logger.warning("dbt clean failed, but attempting to continue.")
    
    success_deps = run_dbt("deps")
    if not success_deps:
        raise RuntimeError("dbt deps failed.")
    return success_deps



@task(
    name="dbt_seed",
    description="Load governed reference data (dbt/seeds/reference) into Postgres and ClickHouse",
    retries=2,
    retry_delay_seconds=30,
)
def dbt_seed_task() -> bool:
    logger = get_run_logger()
    logger.info("Loading reference data seeds.")
    # Silver tests read the seeds in Postgres; gold dimensions read them in ClickHouse.
    for target in ("dev", "clickhouse"):
        if not run_dbt(f"seed --target {target}"):
            raise RuntimeError(f"dbt seed failed on {target} target.")
    return True


@task(
    name="dbt_bronze",
    description="Run dbt bronze models against Postgres",
    retries=2,
    retry_delay_seconds=30,
)
def dbt_bronze_task() -> bool:
    logger = get_run_logger()
    logger.info("Running dbt bronze models.")
    success = run_dbt("run --select bronze_trips bronze_weather --target dev")
    if not success:
        raise RuntimeError("dbt bronze run failed.")
    return success


@task(
    name="dbt_silver",
    description="Run dbt silver models against Postgres",
    retries=2,
    retry_delay_seconds=30,
)
def dbt_silver_task() -> bool:
    logger = get_run_logger()
    logger.info("Running dbt silver models.")
    success = run_dbt(
        "run --select int_trips_cleaned silver_trips silver_trips_rejected "
        "int_weather_cleaned silver_weather --target dev"
    )
    if not success:
        raise RuntimeError("dbt silver run failed.")
    return success


@task(
    name="dbt_elementary",
    description="Initialise Elementary models in elementary schema",
    retries=1,
    retry_delay_seconds=30,
)
def dbt_elementary_task() -> bool:
    logger = get_run_logger()
    logger.info("Running Elementary setup.")
    success = run_dbt("run --select elementary --target dev")
    if not success:
        raise RuntimeError("Elementary setup failed.")
    return success


@task(
    name="dbt_snapshot",
    description="Run dbt snapshot for SCD Type 2 station history",
    retries=2,
    retry_delay_seconds=30,
)
def dbt_snapshot_task() -> bool:
    logger = get_run_logger()
    logger.info("Running dbt snapshot.")
    success = run_dbt("snapshot --target dev")
    if not success:
        raise RuntimeError("dbt snapshot failed.")
    return success


@task(
    name="dbt_gold",
    description="Run dbt gold models against ClickHouse",
    retries=2,
    retry_delay_seconds=30,
)
def dbt_gold_task() -> bool:
    logger = get_run_logger()
    logger.info("Running dbt gold models.")
    success = run_dbt("run --select gold.* marts.* --target clickhouse")
    if not success:
        raise RuntimeError("dbt gold run failed.")
    return success


@task(
    name="refresh_gold_serving_views",
    description="Force an immediate SYSTEM REFRESH VIEW on gold's Refreshable "
    "Materialized Views so they're guaranteed fresh right after this run, "
    "rather than waiting for their independent 1-day ClickHouse schedule",
    retries=2,
    retry_delay_seconds=30,
)
def refresh_gold_serving_views_task() -> bool:
    logger = get_run_logger()
    logger.info("Refreshing gold serving-layer materialized views.")
    success = run_dbt(
        "run-operation refresh_materialized_view "
        "--args '{view_name: marts.daily_ride_summary}' --target clickhouse"
    )
    if not success:
        raise RuntimeError("Refreshing gold serving-layer materialized view failed.")
    return success


@task(
    name="dbt_elementary_clickhouse",
    description="Initialise Elementary models in ClickHouse — separate from the "
    "Postgres ones dbt_elementary_task builds, needed for elementary tests "
    "(e.g. volume_anomalies) on gold models",
    retries=1,
    retry_delay_seconds=30,
)
def dbt_elementary_clickhouse_task() -> bool:
    logger = get_run_logger()
    logger.info("Running Elementary setup against ClickHouse.")
    success = run_dbt("run --select elementary --target clickhouse")
    if not success:
        raise RuntimeError("Elementary setup on ClickHouse failed.")
    return success


@task(
    name="dbt_test",
    description="Run dbt tests across all layers",
    retries=1,
    retry_delay_seconds=30,
)
def dbt_test_task(target: str = "dev", models: str = "") -> bool:
    logger = get_run_logger()
    logger.info(f"Running dbt tests against {target} target.")
    select = f"--select {models}" if models else ""
    success = run_dbt(f"test {select} --target {target}")
    if not success:
        raise RuntimeError(f"dbt tests failed on {target} target.")
    return success


@task(
    name="dbt_docs_generate",
    description="Generate dbt docs (model docs, column descriptions, tests, lineage) as the project catalog",
    retries=1,
    retry_delay_seconds=30,
)
def dbt_docs_generate_task() -> bool:
    logger = get_run_logger()
    logger.info("Generating dbt docs artifacts.")
    success = run_dbt("docs generate --target dev")
    if not success:
        raise RuntimeError("dbt docs generate failed.")
    return success


@task(
    name="elementary_report_generate",
    description="Generate Elementary's anomaly/observability report into target/elementary, published alongside dbt docs",
    retries=1,
    retry_delay_seconds=30,
)
def elementary_report_task() -> bool:
    logger = get_run_logger()
    logger.info("Generating Elementary report.")

    # edr doesn't create parent directories for --file-path itself.
    (DBT_PROJECT_DIR / "target" / "elementary").mkdir(parents=True, exist_ok=True)

    result = subprocess.run(
        "edr report --profiles-dir . --project-dir . --profile-target dev "
        "--file-path target/elementary/index.html --open-browser false",
        shell=True,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )

    if result.stdout:
        logger.info(result.stdout)
    if result.stderr:
        logger.warning(result.stderr)

    if result.returncode != 0:
        logger.error("Elementary report generation failed.")
        raise RuntimeError("Elementary report generation failed.")
    return True


def notify_slack(message: str) -> None:
    try:
        SlackWebhook.load("citibike-alerts").notify(message)
    except Exception as e:
        logging.getLogger(__name__).warning(f"Slack alert failed (non-fatal): {e}")


def alert_on_failure(flow, flow_run, state):
    notify_slack(
        f"Pipeline failed: {flow_run.name}\n"
        f"State: {state.message}\n"
        f"View: http://localhost:4200/runs/flow-run/{flow_run.id}"
    )


@flow(
    name="citibike_pipeline",
    description="Citi Bike data pipeline: Ingest from S3 to MinIO, load to Postgres, transform with dbt, test all layers",
    log_prints=True,
    on_failure=[alert_on_failure],
)
def citibike_pipeline():
    logger = get_run_logger()
    config = Config()

    logger.info("Pipeline flow started.")

    check_replaced_files_task(config)

    pending_files = find_pending_files_task(config)
    if not pending_files:
        logger.info("No new Citi Bike files, nothing to do.")
        return
    logger.info(f"{len(pending_files)} unprocessed file(s): {pending_files}")

    # Ingest to MinIO
    ingest_task(config)

    # Bronze and silver in Postgres
    bronze_load_task(config)
    weather_ingest_task(config)
    quality_check_task(config)
    dbt_deps_task()
    dbt_seed_task()
    dbt_bronze_task()
    dbt_silver_task()
    dbt_elementary_task()

    # Snapshot and Gold in ClickHouse
    dbt_snapshot_task()
    dbt_gold_task()
    refresh_gold_serving_views_task()
    dbt_elementary_clickhouse_task()

    # Tests across all layers
    dbt_test_task(
        target="dev",
        models="bronze_trips int_trips_cleaned silver_trips silver_trips_rejected "
        "bronze_weather int_weather_cleaned silver_weather",
    )
    dbt_test_task(target="clickhouse", models="gold.* marts.* fact_trips_reconciles_with_silver_trips summary_metrics_reconcile")

    mark_files_processed_task(config, pending_files)

    # Docs as the project catalog, plus Elementary's observability report
    dbt_docs_generate_task()
    elementary_report_task()

    logger.info("Pipeline flow completed successfully.")


if __name__ == "__main__":
    citibike_pipeline()
