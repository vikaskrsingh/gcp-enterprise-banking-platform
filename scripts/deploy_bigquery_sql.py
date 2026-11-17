"""
Deploy BigQuery SQL Scripts to GCP Project with Environment-Aware Dataset Names
"""

import os
import re
import subprocess
import sys
from pathlib import Path

PROJECT_ID = "uplifted-logic-425918-a7"
ENVIRONMENT = "dev"
SQL_DIR = Path(r"c:\Users\vikas\gcp-project\bigquery\sql")

def deploy_sql():
    sql_files = sorted(SQL_DIR.glob("*.sql"))
    if not sql_files:
        print("No SQL files found in", SQL_DIR)
        return False

    print(f"Found {len(sql_files)} SQL files to deploy to {PROJECT_ID} (env: {ENVIRONMENT})...")

    # Mapping of base dataset name to environment-suffixed name
    replacements = [
        (r"`bank_raw\b", f"`bank_raw_{ENVIRONMENT}"),
        (r"`bank_dwh\b", f"`bank_dwh_{ENVIRONMENT}"),
        (r"`bank_marts\b", f"`bank_marts_{ENVIRONMENT}"),
        (r"\bbank_raw\.", f"bank_raw_{ENVIRONMENT}."),
        (r"\bbank_dwh\.", f"bank_dwh_{ENVIRONMENT}."),
        (r"\bbank_marts\.", f"bank_marts_{ENVIRONMENT}."),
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
                f"--project_id={PROJECT_ID}",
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
    deploy_sql()
