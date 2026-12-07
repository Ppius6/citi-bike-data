"""
Pre-commit check: the reporting layer must stay documented
(docs/governance/decisions/0012).

Fails when a gold or marts model, a reference seed, or any column listed for
them has no description. Uses `dbt parse`, which needs no database connection,
and writes to a temporary folder so dbt/target (served as the docs site) is
left alone.

Columns that exist in the database but are missing from schema.yml can only be
seen in catalog.json, which the pipeline rebuilds. Those are reported as
warnings, because the catalog may be older than the code being committed.
"""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "dbt"
DOCUMENTED_SCHEMAS = {"gold", "marts", "reference", "ml"}


def parse_manifest() -> dict:
    # Parsing renders profiles.yml, which reads passwords from the environment;
    # placeholders are enough because nothing connects.
    env = {"DB_PASSWORD": "parse-only", "CLICKHOUSE_ENGINEER_PASSWORD": "parse-only", **os.environ}
    with tempfile.TemporaryDirectory() as target:
        result = subprocess.run(
            ["dbt", "parse", "--profiles-dir", ".", "--target-path", target, "--quiet"],
            cwd=DBT_PROJECT_DIR, env=env, capture_output=True, text=True,
        )
        if result.returncode != 0:
            sys.exit(f"dbt parse failed:\n{result.stdout}{result.stderr}")
        return json.loads((Path(target) / "manifest.json").read_text())


def main() -> int:
    manifest = parse_manifest()
    catalog_path = DBT_PROJECT_DIR / "target" / "catalog.json"
    catalog = json.loads(catalog_path.read_text())["nodes"] if catalog_path.exists() else {}

    errors, warnings = [], []
    for unique_id, node in manifest["nodes"].items():
        if node["resource_type"] not in ("model", "seed") or node["schema"] not in DOCUMENTED_SCHEMAS:
            continue
        name = f"{node['schema']}.{node['name']}"
        if not node.get("description", "").strip():
            errors.append(f"{name}: no description")
        documented = {col.lower() for col in node["columns"]}
        for column, props in node["columns"].items():
            if not props.get("description", "").strip():
                errors.append(f"{name}.{column}: no description")
        for column in catalog.get(unique_id, {}).get("columns", {}).values():
            if column["name"].lower() not in documented:
                warnings.append(f"{name}.{column['name']}: in the database but not in schema.yml")

    for warning in warnings:
        print(f"warning: {warning}")
    for error in errors:
        print(f"error: {error}")
    if errors:
        print(f"\n{len(errors)} undocumented item(s) in the reporting layer. Add descriptions to schema.yml.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
