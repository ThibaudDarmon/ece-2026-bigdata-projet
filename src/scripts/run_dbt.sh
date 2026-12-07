#!/usr/bin/env bash
set -euo pipefail

export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
eval "$(uv run python -c "
import boto3
creds = boto3.Session(profile_name='default').get_credentials().get_frozen_credentials()
print(f'export AWS_ACCESS_KEY_ID=\"{creds.access_key}\"')
print(f'export AWS_SECRET_ACCESS_KEY=\"{creds.secret_key}\"')
print(f'export AWS_SESSION_TOKEN=\"{creds.token}\"')
")"

echo "=== Exécution dbt build (DuckDB -> S3 Parquet) ==="
echo "Namespace : $KUBERNETES_NAMESPACE | Date : $(date)"
uv run dbt build --project-dir src/dbt_velib --profiles-dir src/dbt_velib
