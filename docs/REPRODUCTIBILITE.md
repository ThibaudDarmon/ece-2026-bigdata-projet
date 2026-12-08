# Procédure de reproductibilité (run complet sur un autre compte Onyxia)

Objectif : rejouer **tout le pipeline** (Bronze → Silver/Gold dbt+DuckDB, benchmark CSV vs Parquet,
PySpark, Iceberg + vérification croisée) sur **son propre compte Onyxia**, et produire ses propres captures.

Durée estimée : 20 à 30 minutes. Tout se fait dans **un seul service Onyxia, lancé le jour même**
(les clés S3 Onyxia sont temporaires et expirent).

> Aucun chemin n'est codé en dur sur le compte d'Arys : le bucket est déduit de `$KUBERNETES_NAMESPACE`
> (ex. `user-t-darmon-ece`). Seul l'endpoint S3 `s3.seaweedfs.adm.adaltas.cloud` est écrit en dur
> (dans `src/dbt_velib/profiles.yml`), mais il est commun à tous les comptes de la plateforme.

---

## 0. Lancer le bon service Onyxia

1. Sur Onyxia, lancer un service **VSCode-pyspark** (c'est celui utilisé pour le run de référence :
   il fournit `spark-submit`, Java 21 et les jars S3A).
2. Ouvrir un terminal dans VS Code (`Ctrl+ù` ou *Terminal → New Terminal*).

## 1. Récupérer le projet

```bash
cd ~/work
git clone https://github.com/ThibaudDarmon/ece-2026-bigdata-projet.git
cd ece-2026-bigdata-projet
```

## 2. Vérifier l'environnement (à faire à chaque nouveau service)

```bash
echo "Namespace : $KUBERNETES_NAMESPACE"   # doit afficher user-t-darmon-ece
echo "Endpoint  : $AWS_S3_ENDPOINT"
aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/"   # doit lister le bucket sans erreur
```

**Si la dernière commande échoue** (profil `default` absent ou endpoint inconnu), recréer le profil
à partir des variables qu'Onyxia injecte :

```bash
mkdir -p ~/.aws
cat > ~/.aws/credentials <<EOF
[default]
aws_access_key_id = $AWS_ACCESS_KEY_ID
aws_secret_access_key = $AWS_SECRET_ACCESS_KEY
aws_session_token = $AWS_SESSION_TOKEN
EOF
cat > ~/.aws/config <<EOF
[default]
region = us-east-1
endpoint_url = https://${AWS_S3_ENDPOINT#https://}
EOF
aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/"
```

> Les scripts lisent les clés via le profil `default` (boto3 / aws CLI), pas directement les
> variables d'environnement. Si les clés ont expiré (erreur `ExpiredToken` / `403`), le plus simple
> est de relancer un service Onyxia neuf et de reprendre à l'étape 1.

Installer `uv` s'il n'est pas présent, puis les dépendances (Python 3.14 est téléchargé par uv) :

```bash
command -v uv || pip install --user uv
uv sync
```

Variable optionnelle : `LAB_BUCKET_NAME` (par défaut = `$KUBERNETES_NAMESPACE`). Inutile de la définir
si le bucket porte le nom du namespace.

## 3. Bronze : envoyer les 18 CSV bruts sur S3

Le pipeline lit `s3://<bucket>/raw/velib/<date>/<matin|soir>/*.csv`. Les envois faits le 4 décembre
sont sous `bronze/velib/…` : ils **ne sont pas lus** par le pipeline, il faut donc lancer cet envoi.

```bash
chmod +x src/scripts/*.sh
./src/scripts/upload_raw_s3.sh
```

Attendu : `Upload terminé : 18 fichiers envoyés.` puis `Total Objects: 18`, `Total Size: 3.0 MiB`.

📸 **Capture 01** : le terminal avec le namespace `user-t-darmon-ece`, la date et la liste des 18 fichiers.

*(Optionnel)* audit qualité du Bronze : `uv run python src/scripts/audit_qualite_duckdb.py`
(montre les fichiers du 3 décembre matin sans métadonnées).

## 4. Silver & Gold avec dbt + DuckDB

```bash
./src/scripts/run_dbt.sh
```

Attendu : 4 modèles + 14 tests, dernière ligne `Done. PASS=18 WARN=0 ERROR=0 SKIP=0 TOTAL=18`.
Les Parquet sont écrits dans `s3://<bucket>/processed/silver_dbt/` et `processed/gold_dbt/`.

📸 **Capture 02** : l'en-tête `Namespace : user-t-darmon-ece | Date : …` et la ligne `PASS=18`.

## 5. Benchmark CSV vs Parquet

```bash
uv run python src/scripts/benchmark_csv_vs_parquet.py
```

Attendu : gain de stockage d'environ 80 % et accélération de l'ordre de x20 (le temps exact varie
d'un run à l'autre, c'est normal), puis les tableaux Matin vs Soir.

📸 **Capture 03** : les sections 1 et 2 (stockage + temps de requête) et le tableau Matin vs Soir.

## 6. Même pipeline en PySpark

À lancer **après** l'étape 4 (indépendant, mais l'étape 7 compare les deux) :

```bash
./src/scripts/run_pyspark.sh
```

Attendu : `Silver PySpark : 27,450 lignes | Réparées : 6,100 | Communes nulles restantes : 0`,
le TOP 10 Gold, puis `Pipeline PySpark terminé en … s.`

📸 **Capture 04** : la ligne `Lecture Bronze S3 … s3a://user-t-darmon-ece/raw/velib`, la ligne Silver et le TOP 10.
(Les logs Spark sont longs : faire défiler pour que ces lignes soient à l'écran.)

## 7. Iceberg (2 snapshots + Time Travel) et vérification croisée DuckDB / PySpark

Nécessite que les étapes 4 et 6 aient tourné.

```bash
uv run python src/scripts/pipeline_iceberg_et_verif.py
```

Attendu : `Nombre de snapshots Iceberg : 2`, le Time Travel (snapshot 1 < snapshot 2), et un tableau
de vérification avec `ecarts_d_minus_s = 0` et `ecarts_s_minus_d = 0`.

📸 **Capture 05** : toute la sortie du script.

## 8. Vérifier ce qui a été produit sur S3

```bash
aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/" --recursive --summarize --human-readable \
  | grep -E "processed/|warehouse_iceberg/.*metadata|Total"
```

📸 **Capture 06** (ou depuis l'onglet *Mes fichiers* d'Onyxia) : les dossiers `raw/`, `processed/`
et `warehouse_iceberg/` dans le bucket `user-t-darmon-ece`.

---

## Où ranger les captures

Ne pas écraser celles d'Arys : les mettre dans un sous-dossier dédié.

```
evidence/run-thibaud/
├── 01_s3_raw_velib.png
├── 02_dbt_build_pass.png
├── 03_benchmark_csv_parquet.png
├── 04_pyspark_run.png
├── 05_iceberg_timetravel_verif.png
└── 06_s3_bucket_final.png
```

Conseils pour des captures probantes : le nom du namespace et la date doivent être visibles
(les scripts les affichent), ainsi que l'invite `onyxia@vscode-pyspark-…`.

Pour les ajouter au dépôt, depuis le terminal Onyxia (après avoir glissé les PNG dans
`evidence/run-thibaud/` via l'explorateur VS Code) :

```bash
git add evidence/run-thibaud/
git commit -m "docs(evidence): captures du run de reproductibilité sur le compte de Thibaud"
git push
```

(ou depuis le clone local sur le PC, même chose.)

## Dépannage rapide

| Symptôme | Cause probable | Correctif |
|---|---|---|
| `ProfileNotFound: default` | pas de `~/.aws/credentials` | bloc de l'étape 2 |
| `ExpiredToken`, `403 Forbidden` | clés Onyxia expirées | relancer un service neuf |
| `KeyError: 'KUBERNETES_NAMESPACE'` | hors Onyxia | `export LAB_BUCKET_NAME=user-t-darmon-ece` |
| dbt : `No files found that match the pattern …raw/velib…` | étape 3 non faite | `./src/scripts/upload_raw_s3.sh` |
| `spark-submit: command not found` | mauvais service | utiliser *VSCode-pyspark* |
| Iceberg : `No files found … silver_spark` / `gold_spark` | étape 6 non faite | `./src/scripts/run_pyspark.sh` |
