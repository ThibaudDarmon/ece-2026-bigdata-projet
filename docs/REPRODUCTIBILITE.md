# Procédure de reproductibilité (run complet sur un autre compte Onyxia)

Objectif : rejouer **tout le pipeline** (Bronze → Silver/Gold dbt+DuckDB, benchmark CSV vs Parquet,
PySpark, Iceberg + vérification croisée) sur **son propre compte Onyxia**, et produire ses propres captures.

Consigne du cours : **chaque capture doit montrer le namespace Onyxia (`user-t-darmon-ece`) ainsi que
la date et l'heure**, sinon elle ne compte pas. Il faut au minimum le contenu du bucket S3 (données brutes
et traitées) et une trace d'exécution par composant. Les commandes ci-dessous affichent donc toujours
le namespace et la date avant chaque script.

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

**Si la dernière commande échoue**, deux cas rencontrés lors du run du 9 décembre :

- **`ProfileNotFound` / profil `default` absent** (fréquent sur un service neuf) ;
- **`InvalidAccessKeyId`** (ou `ExpiredToken`, `403`) : les clés injectées dans le service au moment de
  son lancement sont périmées (service lancé un jour précédent, ou clés renouvelées depuis).

Solution la plus fiable : dans Onyxia, ouvrir **Mon compte → Stockage de données** (connexion au
stockage S3), choisir le script **« AWS CLI » (shared profile)**, le copier puis le coller dans le
terminal du service. Il écrit `~/.aws/credentials` et `~/.aws/config` avec des clés fraîches pour le
profil `default`. Relancer ensuite `aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/"`.
Si ça échoue encore, supprimer le service et en relancer un neuf (il reçoit des clés du jour).

À défaut, on peut aussi recréer le profil à partir des variables qu'Onyxia a injectées dans le service
(seulement si ces clés sont encore valides, donc si le service a été lancé aujourd'hui) :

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
> variables d'environnement : c'est donc ce profil qu'il faut garder à jour.

Définir un petit raccourci qui affiche le namespace et l'heure de Paris (à retaper si tu ouvres un
nouveau terminal) :

```bash
stamp() { echo ">>> Namespace : $KUBERNETES_NAMESPACE | $(TZ=Europe/Paris date '+%d/%m/%Y %H:%M:%S %Z')"; }
stamp
```

Installer `uv` s'il n'est pas présent, puis les dépendances (Python 3.14 est téléchargé par uv) :

```bash
command -v uv || pip install --user uv
uv sync
```

> Le projet est déclaré comme application (`[tool.uv] package = false` dans `pyproject.toml`) :
> `uv sync` et `uv run` installent seulement les dépendances, sans chercher de module Python à
> construire. Plus besoin de `--no-install-project` ni de `UV_NO_SYNC=1`.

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

📸 **Capture `07_s3_raw_velib_thibaud.png`** : le terminal avec le namespace `user-t-darmon-ece`, la date et la liste des 18 fichiers.

*(Optionnel)* audit qualité du Bronze : `stamp; uv run python src/scripts/audit_qualite_duckdb.py`
(montre les fichiers du 3 décembre matin sans métadonnées).

## 4. Silver & Gold avec dbt + DuckDB

```bash
./src/scripts/run_dbt.sh
```

Attendu : 4 modèles + 14 tests, dernière ligne `Done. PASS=18 WARN=0 ERROR=0 SKIP=0 TOTAL=18`.
Les Parquet sont écrits dans `s3://<bucket>/processed/silver_dbt/` et `processed/gold_dbt/`.

📸 **Captures `08a_` / `08b_dbt_build_thibaud.png`** : l'en-tête `Namespace : user-t-darmon-ece | Date : …` et la ligne `PASS=18`.

## 5. Benchmark CSV vs Parquet

```bash
stamp; uv run python src/scripts/benchmark_csv_vs_parquet.py
```

Attendu : gain de stockage d'environ 80 % et accélération de l'ordre de x20 (le temps exact varie
d'un run à l'autre, c'est normal), puis les tableaux Matin vs Soir.

📸 **Capture `09_benchmark_csv_parquet_thibaud.png`** : les sections 1 et 2 (stockage + temps de requête) et le tableau Matin vs Soir.

## 6. Même pipeline en PySpark

À lancer **après** l'étape 4 (indépendant, mais l'étape 7 compare les deux) :

```bash
./src/scripts/run_pyspark.sh
```

Attendu : `Silver PySpark : 27,450 lignes | Réparées : 6,100 | Communes nulles restantes : 0`,
le TOP 10 Gold, puis `Pipeline PySpark terminé en … s.`

📸 **Captures `10a_` / `10b_pyspark_run_thibaud.png`** : l'en-tête `Namespace : … | Date : …`, la ligne `Lecture Bronze S3 … s3a://user-t-darmon-ece/raw/velib`, la ligne Silver et le TOP 10.
(Les logs Spark sont longs : agrandir le terminal ou faire deux captures, `10a_` et `10b_`, pour que l'en-tête et le résultat soient visibles.)

## 7. Iceberg (2 snapshots + Time Travel) et vérification croisée DuckDB / PySpark

Nécessite que les étapes 4 et 6 aient tourné.

```bash
stamp; uv run python src/scripts/pipeline_iceberg_et_verif.py
```

Attendu : `Nombre de snapshots Iceberg : 2`, le Time Travel (snapshot 1 < snapshot 2), et un tableau
de vérification avec `ecarts_d_minus_s = 0` et `ecarts_s_minus_d = 0`.

📸 **Capture `11_iceberg_verif_thibaud.png`** : toute la sortie du script.

## 8. Vérifier ce qui a été produit sur S3

```bash
stamp
aws s3 --profile default ls "s3://$KUBERNETES_NAMESPACE/" --recursive --summarize --human-readable \
  | grep -E "processed/|warehouse_iceberg/.*metadata|Total"
```

📸 **Capture `12_s3_bucket_raw_processed_thibaud.png`** : la ligne `stamp`, puis les fichiers `raw/`
(brut), `processed/` (traité) et `warehouse_iceberg/` du bucket `user-t-darmon-ece`. C'est la capture
exigée « contenu du bucket S3, brut et traité ».

---

## Où ranger les captures

La consigne demande des captures **numérotées directement dans `evidence/`** (`01_…`, `02_…`).
Celles d'Arys occupent `01` à `06` : celles du run de Thibaud (9 déc. 2026) vont de `07` à `12`.

```
evidence/
├── 01_s3_raw_velib.png                    (Arys)
├── 02_dbt_build_pass.png                  (Arys)
├── 03_pyspark_run.png                     (Arys)
├── 04_iceberg_timetravel_verif.png        (Arys)
├── 05_s3_processed.png                    (Arys)
├── 06_benchmark.png                       (Arys)
├── 07_s3_raw_velib_thibaud.png            upload Bronze (étape 3)
├── 08a/08b_dbt_build_thibaud.png          dbt + DuckDB, PASS=18 (étape 4)
├── 09_benchmark_csv_parquet_thibaud.png   benchmark (étape 5)
├── 10a/10b_pyspark_run_thibaud.png        PySpark (étape 6)
├── 11_iceberg_verif_thibaud.png           Iceberg + 0 écart (étape 7)
└── 12_s3_bucket_raw_processed_thibaud.png contenu du bucket, brut et traité (étape 8)
```

**Checklist pour chaque capture** (sinon elle n'est pas comptée) :
- le namespace `user-t-darmon-ece` est lisible (ligne `stamp` ou en-tête `Namespace :` des scripts) ;
- la date et l'heure sont lisibles (même ligne). En plus, laisser l'horloge Windows visible dans la
  barre des tâches ne coûte rien ;
- le résultat attendu de l'étape est à l'écran (faire défiler les logs Spark si besoin).

Pour les ajouter au dépôt, depuis le terminal Onyxia (après avoir glissé les PNG dans `evidence/`
via l'explorateur VS Code) :

```bash
git add evidence/*_thibaud.png
git commit -m "docs(evidence): captures du run de reproductibilité sur le compte de Thibaud"
git push
```

(ou depuis le clone local sur le PC, même chose.) Penser à citer chaque capture par son numéro
dans le rapport PDF.

## Dépannage rapide

| Symptôme | Cause probable | Correctif |
|---|---|---|
| `ProfileNotFound: default` | pas de `~/.aws/credentials` (service neuf) | script « AWS CLI » de *Mon compte → Stockage de données* (étape 2) |
| `InvalidAccessKeyId`, `ExpiredToken`, `403 Forbidden` | clés du service périmées | même script, ou relancer un service neuf |
| `Expected a Python module at src/ece_2026_bigdata_projet/__init__.py` | ancienne version du dépôt | `git pull` (corrigé par `package = false`) |
| `KeyError: 'KUBERNETES_NAMESPACE'` | hors Onyxia | `export LAB_BUCKET_NAME=user-t-darmon-ece` |
| dbt : `No files found that match the pattern …raw/velib…` | étape 3 non faite | `./src/scripts/upload_raw_s3.sh` |
| `spark-submit: command not found` | mauvais service | utiliser *VSCode-pyspark* |
| Iceberg : `No files found … silver_spark` / `gold_spark` | étape 6 non faite | `./src/scripts/run_pyspark.sh` |
