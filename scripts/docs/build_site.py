"""
Build the local documentation site in dbt/target (docs/governance/decisions/0012):

  /            dbt docs (models, columns, tests, lineage)
  /columns/    column definitions, glossary and sources
  /model/      Power BI model catalog
  /elementary/ Elementary report (built separately by the pipeline)

dbt writes catalog.json (real column types) for one target at a time, so docs
are generated for Postgres (bronze, silver) and ClickHouse (gold, marts) and
the two catalogs are merged.

Run by the pipeline after each processing run, or by hand:
    docker compose exec -w /app prefect-worker python -m scripts.docs.build_site
"""

import json
import logging
import subprocess
from pathlib import Path

from scripts.docs import build_report_docs

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "dbt"
TARGET_DIR = DBT_PROJECT_DIR / "target"


def _dbt(command: str) -> None:
    result = subprocess.run(
        f"dbt {command} --profiles-dir .",
        shell=True, cwd=DBT_PROJECT_DIR, capture_output=True, text=True,
    )
    if result.returncode != 0:
        logger.error(result.stdout[-4000:])
        raise RuntimeError(f"dbt {command} failed")


def build_site() -> None:
    _dbt("docs generate --target dev")
    postgres_catalog = json.loads((TARGET_DIR / "catalog.json").read_text())

    _dbt("docs generate --target clickhouse")
    catalog_path = TARGET_DIR / "catalog.json"
    catalog = json.loads(catalog_path.read_text())

    # Keep ClickHouse entries and add the Postgres-only ones.
    for section in ("nodes", "sources"):
        catalog[section] = {**postgres_catalog[section], **catalog[section]}
    catalog["errors"] = (postgres_catalog.get("errors") or []) + (catalog.get("errors") or [])
    catalog_path.write_text(json.dumps(catalog))

    build_report_docs.main(str(TARGET_DIR))
    logger.info("Documentation site built in %s", TARGET_DIR)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    build_site()
