#!/usr/bin/env bash
# Crée (ou met à jour) les ConfigMaps qui contiennent le code monté dans les pods.
# À lancer depuis la racine du repo, après chaque modification du code :
#   bash k8s/creer-configmaps-code.sh            # namespace courant
#   NAMESPACE=user-t-darmon-ece bash k8s/creer-configmaps-code.sh
set -euo pipefail

NS_ARGS=()
if [[ -n "${NAMESPACE:-}" ]]; then NS_ARGS=(-n "$NAMESPACE"); fi

apply_cm() {  # nom, puis les --from-file=...
  local name="$1"; shift
  kubectl "${NS_ARGS[@]}" create configmap "$name" "$@" --dry-run=client -o yaml \
    | kubectl "${NS_ARGS[@]}" apply -f -
}

# Collecteur (CronJob velib-snapshots)
apply_cm velib-collector-script \
  --from-file=collecteur-velib/collect_velib.py

# Projet dbt (Job velib-dbt-silver-gold) : clés plates, l'arborescence est recréée par "items"
apply_cm velib-dbt-project \
  --from-file=src/dbt_velib/dbt_project.yml \
  --from-file=src/dbt_velib/profiles.yml \
  --from-file=src/dbt_velib/models/schema.yml \
  --from-file=src/dbt_velib/models/silver/stg_velib_snapshots.sql \
  --from-file=src/dbt_velib/models/silver/dim_station.sql \
  --from-file=src/dbt_velib/models/gold/gold_commune_fenetre.sql \
  --from-file=src/dbt_velib/models/gold/gold_top_saturation.sql \
  --from-file=src/dbt_velib/tests/assert_velos_sum_matches_total.sql

# Scripts PySpark et Iceberg (Jobs velib-pyspark-etl, velib-iceberg-verif, SparkApplication)
apply_cm velib-pyspark-code \
  --from-file=src/scripts/pipeline_pyspark.py \
  --from-file=src/scripts/pipeline_iceberg_et_verif.py

echo "ConfigMaps de code à jour."
