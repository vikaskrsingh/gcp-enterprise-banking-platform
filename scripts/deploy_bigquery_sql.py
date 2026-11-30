"""
Deploy BigQuery SQL Scripts to GCP Project with Environment-Aware Dataset Names
"""

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

# Add project root to sys.path for config import
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config.platform_config import config as default_config

SQL_DIR = Path(__file__).resolve().parent.parent / "bigquery" / "sql"

def deploy_sql(project_id: str = None, environment: str = None):
    project_id = project_id or default_config.project_id
    environment = environment or default_config.environment
    sql_files = sorted(SQL_DIR.glob("*.sql"))
    if not sql_files:
        print("No SQL files found in", SQL_DIR)
        return False

    print(f"Found {len(sql_files)} SQL files to deploy to {project_id} (env: {environment})...")

    # Mapping of base dataset name to environment-suffixed name
    replacements = [
        (r"`bank_raw\b", f"`bank_raw_{environment}"),
        (r"`bank_dwh\b", f"`bank_dwh_{environment}"),
        (r"`bank_marts\b", f"`bank_marts_{environment}"),
        (r"\bbank_raw\.", f"bank_raw_{environment}."),
        (r"\bbank_dwh\.", f"bank_dwh_{environment}."),
        (r"\bbank_marts\.", f"bank_marts_{environment}."),
        (r"\$\{PROJECT_ID\}-lake-silver", f"{project_id}-lake-silver-{environment}"),
        (r"\$\{PROJECT_ID\}", project_id),
        (r"us-central1\.biglake-gcs-connection", "us.biglake-gcs-connection"),
    ]

    for sql_file in sql_files:
        print(f"\n--> Executing {sql_file.name}...")
        raw_sql = sql_file.read_text(encoding="utf-8")
        
        # Apply environment replacements
        transformed_sql = raw_sql
        for pattern, repl in replacements:
            transformed_sql = re.sub(pattern, repl, transformed_sql)

        # Write to temporary file for bq command execution
        temp_file = SQL_DIR / f"_temp_{sql_file.name}"
        temp_file.write_text(transformed_sql, encoding="utf-8")

        try:
            cmd = [
                "bq", "query",
                f"--project_id={project_id}",
                "--nouse_legacy_sql",
            ]
            
            # Run command passing the SQL file via stdin
            with open(temp_file, "rb") as f:
                result = subprocess.run(cmd, stdin=f, capture_output=True, text=True, shell=True)
            
            if result.returncode == 0:
                print(f"    SUCCESS: {sql_file.name}")
            else:
                print(f"    ERROR executing {sql_file.name}:")
                print(result.stderr)
        finally:
            if temp_file.exists():
                temp_file.unlink()

    print("\n=== BigQuery DDL Execution Complete ===")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Deploy BigQuery migrations")
    parser.add_argument("--project_id", default=None, help="Target GCP Project ID")
    parser.add_argument("--environment", default=None, help="Target environment (dev, prod)")
    args = parser.parse_args()

    success = deploy_sql(project_id=args.project_id, environment=args.environment)
    sys.exit(0 if success else 1)
