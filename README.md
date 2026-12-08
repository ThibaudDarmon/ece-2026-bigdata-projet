# Projet Big Data ECE 2026 : les Vélib au fil du temps

Étude de l'évolution de la disponibilité des stations Vélib' Métropole entre le **matin (8h-9h)** et le
**soir (17h-18h)**, avec une architecture **médaillon (Bronze / Silver / Gold) sur S3**, deux moteurs de
calcul (**dbt + DuckDB** et **PySpark**), une table **Apache Iceberg** et un déploiement **Kubernetes**.

Auteurs : Thibaud Darmon, Arys Kessali (ECE, 2026). Rapport complet : [`rapport/rapport.pdf`](rapport/rapport.pdf).

## Résultats en bref

| Indicateur | Valeur |
|---|---|
| Données collectées | 18 snapshots CSV (3 déc. matin + soir, 4 déc. matin), 1 525 stations, **27 450 lignes** |
| Lignes réparées (nom, commune, coordonnées manquants) | **6 100** (4 fichiers du 3 déc. 8h20-8h50) |
| Tests qualité dbt | 14 tests de données + 4 modèles : `PASS=18 ERROR=0` |
| Stockage S3, CSV (Bronze) vers Parquet (Silver) | **-81,6 %** |
| Temps de requête DuckDB, CSV vers Parquet | **21× plus rapide** |
| Vérification croisée Gold DuckDB vs PySpark | 138 lignes de chaque côté, **0 écart** |
| Iceberg | 2 snapshots (18 300 puis 27 450 lignes), time travel vérifié |

Côté métier (stations en service, données à jour) : le taux de remplissage moyen passe de **40,4 % le matin à
38,9 % le soir**, mais la part de stations **vides** presque double (**3,5 % vers 6,2 %**) et celle des stations
**pleines** augmente (**1,7 % vers 2,7 %**). Les communes de proche banlieue nord et est se vident le soir
(Saint-Ouen -25 pts, Clichy -22 pts, Montreuil -15 pts), tandis que l'ouest se remplit (Levallois +21 pts,
Neuilly +12 pts, Boulogne +8 pts). Détails dans le [rapport](rapport/rapport.pdf).

## Architecture

```
 opendata.paris.fr (CSV)          ┌──────────────── S3 (Onyxia / SeaweedFS) ────────────────┐
 + GBFS Smovengo (JSON)           │                                                          │
        │                         │  raw/velib/<date>/<matin|soir>/velib_<ts>.csv   BRONZE   │
        ▼                         │                │                                         │
 collecteur-velib/  ── CronJob ──►│                ├── dbt + DuckDB ──► processed/silver_dbt/ │  SILVER
 (Python, K8s)        ou upload   │                │                    processed/gold_dbt/   │  GOLD
                                  │                └── PySpark 4.3 ───► processed/silver_spark│
                                  │                                     processed/gold_spark  │
                                  │  warehouse_iceberg/velib/silver_velib_snapshots (Iceberg) │
                                  └──────────────────────────────────────────────────────────┘
```

| Couche | Contenu | Format |
|---|---|---|
| Bronze | 18 CSV bruts, tels que téléchargés | CSV `;` (3,0 Mio) |
| Silver | `dim_station` (référentiel, 1 525 stations) et `stg_velib_snapshots` (relevés typés, réparés, marqués `is_stale`) | Parquet |
| Gold | `gold_commune_fenetre` (indicateurs par commune et fenêtre) et `gold_top_saturation` (stations les plus souvent vides ou pleines) | Parquet |

## Arborescence

| Chemin | Rôle |
|---|---|
| [`collecteur-velib/`](collecteur-velib/) | Script de collecte + CronJob Kubernetes, et les données brutes collectées (`donnees/`, `donnees-gbfs/`). Voir son [README](collecteur-velib/README.md). |
| [`src/scripts/upload_raw_s3.sh`](src/scripts/upload_raw_s3.sh) | Dépose les 18 CSV dans `s3://<bucket>/raw/velib/` (Bronze) |
| [`src/scripts/audit_qualite_duckdb.py`](src/scripts/audit_qualite_duckdb.py) | Audit qualité de la couche Bronze |
| [`src/dbt_velib/`](src/dbt_velib/) | Projet dbt (DuckDB) : modèles Silver et Gold + tests |
| [`src/scripts/run_dbt.sh`](src/scripts/run_dbt.sh) | Lance `dbt build` avec les identifiants S3 de la session |
| [`src/scripts/benchmark_csv_vs_parquet.py`](src/scripts/benchmark_csv_vs_parquet.py) | Benchmark stockage et requêtes, résultats Matin vs Soir |
| [`src/scripts/pipeline_pyspark.py`](src/scripts/pipeline_pyspark.py), [`run_pyspark.sh`](src/scripts/run_pyspark.sh) | Même pipeline Bronze vers Gold en PySpark 4.3 |
| [`src/scripts/pipeline_iceberg_et_verif.py`](src/scripts/pipeline_iceberg_et_verif.py) | Table Iceberg (2 snapshots, time travel) + vérification croisée DuckDB vs PySpark |
| [`k8s/`](k8s/) | Manifests Kubernetes (voir plus bas) |
| `figures/` | Graphiques PNG tirés des tables Gold *(à venir)* |
| [`evidence/`](evidence/) | Captures d'écran des exécutions |
| [`rapport/`](rapport/) | Rapport final (source Markdown + PDF) |

## Reproduire le projet

Environnement utilisé : service **VSCode-PySpark sur Onyxia** (Python 3.14, Spark 4.3, Java 21), bucket S3
personnel `user-<identifiant>` sur `s3.seaweedfs.adm.adaltas.cloud`. Les clés S3 d'Onyxia sont temporaires
(elles expirent chaque jour) : les scripts les relisent depuis le profil AWS `default` de la session.

```bash
git clone https://github.com/ThibaudDarmon/ece-2026-bigdata-projet.git
cd ece-2026-bigdata-projet
uv sync                                         # dépendances Python (pyproject.toml / uv.lock)

./src/scripts/upload_raw_s3.sh                  # 1. Bronze : 18 CSV vers s3://$KUBERNETES_NAMESPACE/raw/velib/
uv run python src/scripts/audit_qualite_duckdb.py   # 2. audit qualité Bronze
./src/scripts/run_dbt.sh                        # 3. Silver + Gold (dbt + DuckDB), attendu : PASS=18
uv run python src/scripts/benchmark_csv_vs_parquet.py  # 4. benchmark + résultats Matin vs Soir
./src/scripts/run_pyspark.sh                    # 5. même pipeline en PySpark
uv run python src/scripts/pipeline_iceberg_et_verif.py # 6. Iceberg + vérification croisée (0 écart attendu)
```

Le nom du bucket est pris dans `LAB_BUCKET_NAME`, ou à défaut dans `KUBERNETES_NAMESPACE` (fourni par Onyxia).

> **Run de reproductibilité sur un second compte** : *(à compléter : captures du run sur le compte de
> Thibaud, dans `evidence/`)*.

## Kubernetes

- [`k8s/cronjob-velib.yaml`](k8s/cronjob-velib.yaml) : CronJob de collecte (toutes les 10 min, 8h-8h50 et
  17h-17h50, fuseau `Europe/Paris`, plafond de 12 fichiers), avec le script monté depuis une ConfigMap.
- [`k8s/secret-s3.example.yaml`](k8s/secret-s3.example.yaml) : modèle de Secret pour les identifiants S3
  (ne jamais committer le vrai fichier, il est dans `.gitignore`).

*(À compléter : manifests du pipeline de traitement et procédure de validation `kubectl apply --dry-run`.)*

## Limites connues

- 3 fenêtres seulement (2 matins, 1 soir) sur 2 jours de semaine : les résultats sont descriptifs, pas une tendance.
- L'export opendata.paris.fr est rafraîchi avec 20 à 25 min de retard : deux snapshots successifs peuvent
  être proches. 402 relevés antérieurs au 3 décembre (`is_stale`) sont exclus des indicateurs.
- Les 4 fichiers du 3 déc. 8h20-8h50 n'avaient ni nom, ni commune, ni coordonnées : ces champs sont
  reconstruits par jointure sur l'identifiant de station (`dim_station`).
- Le catalogue Iceberg est un catalogue SQL local (SQLite dans `/tmp`) : il ne survit pas à la session.

## Données

Licence ODbL, © Smovengo / Syndicat Autolib' Vélib' Métropole, via opendata.paris.fr.
