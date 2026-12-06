import csv
import json
import logging
from pathlib import Path
from soda.scan import Scan

logger = logging.getLogger(__name__)

REFERENCE_SEEDS_DIR = Path(__file__).resolve().parents[2] / "dbt" / "seeds" / "reference"

# bronze.trips column -> (seed file, seed column). Valid values are read from
# the governed reference seeds (docs/governance/decisions/0009), so this gate,
# the dbt tests and the gold dimensions all use the same list.
REFERENCE_COLUMNS = {
    "member_casual": ("rider_types.csv", "rider_type"),
    "rideable_type": ("bike_types.csv", "bike_type"),
}


def reference_value_checks(table: str = "bronze.trips") -> str:
    """SodaCL checks that each reference column only holds values from its seed."""
    checks = []
    for column, (seed, seed_column) in REFERENCE_COLUMNS.items():
        with open(REFERENCE_SEEDS_DIR / seed, newline="") as f:
            values = sorted({row[seed_column] for row in csv.DictReader(f)})
        checks.append(
            f"  - invalid_count({column}) = 0:\n"
            f"      valid values: {json.dumps(values)}\n"
            f'      name: "{column} only contains values from the {seed} seed"'
        )
    return f"checks for {table}:\n" + "\n".join(checks) + "\n"


def run_quality_checks(
    data_source_name: str, checks_path: Path, connection_config: dict,
    extra_checks: str = "",
) -> bool:
    """Run Soda Core quality checks against a data source.

    Returns True if all checks pass, False otherwise.
    """
    scan = Scan()
    scan.set_data_source_name(data_source_name)
    scan.add_configuration_yaml_str(f"""
        data_source {data_source_name}:
          type: postgres
          host: {connection_config['host']}
          port: {connection_config['port']}
          username: {connection_config['user']}
          password: {connection_config['password']}
          database: {connection_config['database']}
    """)
    scan.add_sodacl_yaml_file(str(checks_path))
    if extra_checks:
        scan.add_sodacl_yaml_str(extra_checks)

    exit_code = scan.execute()

    if exit_code != 0:
        logger.error(f"Quality checks failed with exit code: {exit_code}")
        logger.error(scan.get_logs_text())
        return False

    logger.info("All quality checks passed.")
    return True
