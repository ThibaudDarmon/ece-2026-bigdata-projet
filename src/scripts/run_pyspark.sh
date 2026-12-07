#!/usr/bin/env bash
set -euo pipefail

export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3

eval "$(uv run python -c "
import boto3
creds = boto3.Session(profile_name='default').get_credentials().get_frozen_credentials()
print(f'export AWS_ACCESS_KEY_ID=\"{creds.access_key}\"')
print(f'export AWS_SECRET_ACCESS_KEY=\"{creds.secret_key}\"')
print(f'export AWS_SESSION_TOKEN=\"{creds.token}\"')
")"

echo "=== Exécution Pipeline PySpark -> S3 (Silver & Gold Parquet) ==="
echo "Namespace : $KUBERNETES_NAMESPACE | Date : $(date)"
spark-submit src/scripts/pipeline_pyspark.py
