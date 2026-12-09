# Vélib' : disponibilité des stations le matin et le soir

**Auteurs** : DARMON Thibaud, KESSALI Arys (ECE, Framework Big Data 2026). Rapport : [`rapport/rapport.pdf`](rapport/rapport.pdf).

**Prérequis** : un compte Onyxia avec un service **VSCode-pyspark** (Python 3.14, Spark 4.3, Java 21, `aws` CLI,
profil AWS `default` fourni par Onyxia) et [`uv`](https://docs.astral.sh/uv/). Dépendances figées dans `pyproject.toml` / `uv.lock`.

**Jeu de données** : « Vélib' - Vélos et bornes - Disponibilité temps réel »,
[opendata.paris.fr](https://opendata.paris.fr/explore/dataset/velib-disponibilite-en-temps-reel/)
([data.gouv.fr](https://www.data.gouv.fr/datasets/velib-velos-et-bornes-disponibilite-temps-reel)),
licence ODbL (© Smovengo / Syndicat Autolib' Vélib' Métropole). Téléchargé les **3 et 4 décembre 2026**
(toutes les 10 min, 8h-8h50 et 17h-17h50) : 18 CSV, 27 450 lignes, **3,1 Mo**, inclus dans
[`collecteur-velib/donnees/`](collecteur-velib/donnees/).

**Problématique** : entre 8h-9h et 17h-18h, comment évolue la disponibilité des 1 525 stations Vélib' ?
Le réseau se vide-t-il le soir, et dans quelles communes le déséquilibre est-il le plus fort ?

**Chemins S3** (bucket `s3://$KUBERNETES_NAMESPACE`, ex. `user-a-kessali-ece`, endpoint `s3.seaweedfs.adm.adaltas.cloud`) :

| Données | Préfixe |
|---|---|
| Brutes (Bronze) | `raw/velib/<date>/<matin\|soir>/velib_<date>T<hh-mm>.csv` |
| Silver / Gold (dbt + DuckDB) | `processed/silver_dbt/`, `processed/gold_dbt/` |
| Silver / Gold (PySpark) | `processed/silver_spark/`, `processed/gold_spark/` |
| Table Iceberg | `warehouse_iceberg/velib/silver_velib_snapshots` |

**Reproduction** (dans un terminal du service VSCode-pyspark, environ 5 min) :

```bash
git clone https://github.com/ThibaudDarmon/ece-2026-bigdata-projet.git && cd ece-2026-bigdata-projet
uv sync                                                 # 0. dépendances
./src/scripts/upload_raw_s3.sh                          # 1. Bronze : 18 CSV vers raw/velib/
uv run python src/scripts/audit_qualite_duckdb.py       # 2. audit qualité (6 100 lignes sans métadonnées)
./src/scripts/run_dbt.sh                                # 3. Silver + Gold dbt/DuckDB, attendu PASS=18
uv run python src/scripts/benchmark_csv_vs_parquet.py   # 4. benchmark CSV/Parquet + résultats matin/soir
./src/scripts/run_pyspark.sh                            # 5. même pipeline en PySpark
uv run python src/scripts/pipeline_iceberg_et_verif.py  # 6. Iceberg + vérification croisée, attendu 0 écart
```

**Reprise après erreur** : chaque étape réécrit ses sorties (écrasement), on peut donc relancer l'étape qui a
échoué seule. Les clés S3 d'Onyxia expirent chaque jour : en cas d'erreur 403, relancer un service ou
recharger le profil `default`. Le bucket est pris dans `LAB_BUCKET_NAME`, sinon `KUBERNETES_NAMESPACE`.
Détails et captures attendues : [`docs/REPRODUCTIBILITE.md`](docs/REPRODUCTIBILITE.md).
Collecte (script + CronJob) : [`collecteur-velib/`](collecteur-velib/) et [`k8s/`](k8s/). Preuves : [`evidence/`](evidence/).
