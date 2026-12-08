# Manifests Kubernetes du pipeline Vélib

Le pipeline médaillon complet (Bronze → Silver → Gold sur S3) peut tourner sur Kubernetes
(Onyxia ou minikube). Toutes les ressources portent le label `app.kubernetes.io/part-of: velib-pipeline`.

| Fichier | Ressource | Rôle |
|---|---|---|
| `configmap-pipeline.yaml` | ConfigMap `velib-pipeline-config` | Bucket, endpoint S3, chemins bronze / silver / gold, vue d'ensemble `application.yaml` |
| `secret-s3.example.yaml` | Secret `velib-s3-credentials` | **Modèle** des clés S3 (aucune vraie clé, à copier en `secret-s3.yaml`, ignoré par git) |
| `creer-configmaps-code.sh` | 3 ConfigMaps de code | Monte `collect_velib.py`, le projet dbt et les scripts PySpark / Iceberg dans les pods |
| `cronjob-velib.yaml` | CronJob `velib-snapshots` | Collecte Bronze toutes les 10 min (8h-9h et 17h-18h). **Suspendu** : la collecte est terminée |
| `job-dbt-silver-gold.yaml` | Job `velib-dbt-silver-gold` | `dbt build` : 4 modèles Parquet + tests qualité (DuckDB) |
| `job-pyspark-etl.yaml` | Job `velib-pyspark-etl` | Même pipeline en PySpark 4.3 (`spark-submit`, connecteur S3A) |
| `sparkapplication-pyspark.yaml` | SparkApplication `velib-pyspark-etl` | Variante Spark Operator du Job PySpark (si l'opérateur est installé) |
| `job-iceberg-verif.yaml` | Job `velib-iceberg-verif` | Table Iceberg (2 snapshots, Time Travel) + vérification croisée DuckDB / PySpark |
| `valider_manifests.py` | | Validation hors cluster (schémas stricts + cohérence des ConfigMaps de code) |

## Lancer le pipeline

Depuis la racine du repo, dans le namespace Onyxia (`user-t-darmon-ece`) :

```bash
# 1. Configuration et identifiants (clés Onyxia du jour, elles expirent chaque jour)
kubectl apply -f k8s/configmap-pipeline.yaml
cp k8s/secret-s3.example.yaml k8s/secret-s3.yaml   # puis remplir les 3 valeurs
kubectl apply -f k8s/secret-s3.yaml

# 2. Code monté dans les pods
bash k8s/creer-configmaps-code.sh

# 3. (optionnel) collecte : le CronJob est suspendu, les 18 CSV sont déjà dans raw/velib/
kubectl apply -f k8s/cronjob-velib.yaml

# 4. Silver / Gold, dbt et PySpark en parallèle
kubectl apply -f k8s/job-dbt-silver-gold.yaml -f k8s/job-pyspark-etl.yaml
kubectl wait --for=condition=complete job/velib-dbt-silver-gold job/velib-pyspark-etl --timeout=40m
kubectl logs job/velib-dbt-silver-gold | tail -20     # doit finir par PASS=18 ... ERROR=0

# 5. Iceberg + vérification croisée (lit les sorties des deux Jobs précédents)
kubectl apply -f k8s/job-iceberg-verif.yaml
kubectl logs -f job/velib-iceberg-verif
```

Pour relancer un Job : `kubectl delete job <nom>` puis `kubectl apply` à nouveau
(un Job terminé est aussi supprimé automatiquement après 24 h).

## Valider les manifests

```bash
# Hors cluster : schémas JSON stricts de Kubernetes 1.32 + CRD SparkApplication
uv run --with jsonschema --with pyyaml python k8s/valider_manifests.py

# Avec un cluster : validation par l'API server, sans rien créer
kubectl apply --dry-run=server -f k8s/configmap-pipeline.yaml -f k8s/secret-s3.example.yaml \
  -f k8s/cronjob-velib.yaml -f k8s/job-dbt-silver-gold.yaml -f k8s/job-pyspark-etl.yaml -f k8s/job-iceberg-verif.yaml
```

`sparkapplication-pyspark.yaml` n'est accepté par `kubectl` que si le CRD du Spark Operator est installé.

## Choix techniques

- **ConfigMap / Secret séparés** (lab 2 du cours) : rien de sensible dans la ConfigMap, et le Secret n'est
  versionné que sous forme de modèle. Les clés Onyxia étant temporaires, `AWS_SESSION_TOKEN` est obligatoire.
- **Code monté par ConfigMap** plutôt qu'une image dédiée : pas de registre à gérer, et le repo est privé
  (pas de `git clone` dans le pod). `items` recrée l'arborescence du projet dbt à partir de clés plates.
  Un nouveau modèle dbt doit être ajouté dans `creer-configmaps-code.sh` **et** dans `job-dbt-silver-gold.yaml`
  (le script de validation le vérifie).
- **Jobs avec `backoffLimit`, `activeDeadlineSeconds` et `ttlSecondsAfterFinished`** (lab 3) : un run bloqué
  s'arrête seul et les pods terminés ne s'accumulent pas.
- **PySpark** : `pipeline_pyspark.py` fixe `master("local[2]")`, donc tout le calcul se fait dans un seul pod.
  `hadoop-aws:3.5.0` correspond au Hadoop embarqué par Spark 4.3.0.
