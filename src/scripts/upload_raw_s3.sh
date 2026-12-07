#!/usr/bin/env bash
set -euo pipefail

export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"

echo "=== Upload des 18 snapshots CSV Vélib' vers s3://$LAB_BUCKET_NAME/raw/ ==="
echo "Namespace Onyxia : $KUBERNETES_NAMESPACE"
echo "Date / heure     : $(date)"

count=0
for filepath in collecteur-velib/donnees/*/*.csv; do
  filename="$(basename "$filepath")"
  # velib__2026-12-03__matin__velib_2026-12-03T08-00.csv -> velib/2026-12-03/matin/velib_2026-12-03T08-00.csv
  s3_key="raw/${filename//__//}"
  aws s3 --profile 'default' cp "$filepath" "s3://$LAB_BUCKET_NAME/$s3_key" --quiet
  count=$((count + 1))
done

echo ""
echo "Upload terminé : $count fichiers envoyés."
echo ""
echo "=== Vérification du bucket S3 (raw) ==="
echo "Namespace : $KUBERNETES_NAMESPACE | Date : $(date)"
aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/raw/velib/" --recursive --summarize --human-readable
