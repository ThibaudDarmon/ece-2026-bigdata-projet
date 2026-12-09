---
title: "Les Vélib' au fil du temps : disponibilité des stations le matin et le soir"
subtitle: "Framework Big Data, ECE 2026 · DARMON Thibaud, KESSALI Arys · Groupe [à compléter]"
lang: fr
---

**Dépôt Git :** <https://github.com/ThibaudDarmon/ece-2026-bigdata-projet> · Preuves : dossier `evidence/` (cité [01] à [12])

# 1. Problématique et jeu de données

**Question.** Entre l'heure de pointe du matin (8h-9h) et celle du soir (17h-18h), comment évolue la
disponibilité des stations Vélib', et dans quelles communes le réseau se déséquilibre-t-il le plus ?
Le résultat est vérifiable : il se recalcule à partir des fichiers bruts fournis dans le dépôt.

**Source.** « Vélib' - Vélos et bornes - Disponibilité temps réel », opendata.paris.fr (référencé sur
data.gouv.fr), licence ODbL, © Smovengo / Syndicat Autolib' Vélib' Métropole. Export CSV
`…/velib-disponibilite-en-temps-reel/exports/csv`, téléchargé toutes les 10 minutes le **3 décembre 2026**
(8h00-8h50 et 17h00-17h50) et le **4 décembre 2026** (8h00-8h50) par notre script `collect_velib.py`.

**Taille et schéma.** 18 fichiers CSV de 1 525 stations, **27 450 lignes, 3,1 Mo** (3,0 Mio sur S3).
Séparateur `;`, 15 colonnes : identifiant et nom de station, en fonctionnement (OUI/NON), capacité,
bornettes libres, vélos disponibles (dont mécaniques et électriques), borne de paiement, retour possible,
date d'actualisation, coordonnées GPS, commune et code INSEE, horaires. La date et la fenêtre (matin/soir)
sont portées par le chemin S3 : `raw/velib/<date>/<matin|soir>/velib_<date>T<hh-mm>.csv`.

# 2. Chaîne de traitement et choix techniques

![Architecture médaillon sur le stockage S3 d'Onyxia](architecture.svg){width=82%}

**Bronze** : les 18 CSV bruts sur S3 [01]. **Silver** (Parquet) : `dim_station`, référentiel des 1 525
stations, et `stg_velib_snapshots`, relevés typés, réparés et marqués. **Gold** (Parquet) :
`gold_commune_fenetre` (indicateurs par commune et fenêtre) et `gold_top_saturation` (stations les plus
souvent vides ou pleines). Le moteur principal est **dbt + DuckDB** : DuckDB lit S3 directement, dbt écrit
chaque modèle en Parquet sur S3 et exécute 14 tests [02]. La même chaîne est réécrite en **PySpark 4.3**
(Silver partitionnée par date et fenêtre) [03], puis la Silver est chargée dans une table **Apache Iceberg**
en deux ajouts pour démontrer le chargement incrémental et le *time travel* [04]. Tout tourne dans un service
VSCode-PySpark d'Onyxia ; le bucket est déduit de `$KUBERNETES_NAMESPACE`, sans chemin codé en dur.

| Alternative envisagée | Notre mesure | Décision |
|---|---|---|
| Flux GBFS JSON (`station_status` + `station_information`) au lieu de l'export CSV | 750 Ko par relevé contre 194 Ko en CSV : 18 relevés feraient environ 13,5 Mo, hors de la limite de 5 Mo, et exigent une jointure | Écarté ; CSV retenu |
| Requêter directement les CSV (Bronze) | Parquet Silver : **-81,6 % de stockage** et requête d'agrégation **22× plus rapide** (DuckDB, sans cache) [06] | Parquet pour Silver et Gold |
| Spark comme moteur principal | `dbt build` complet (4 modèles + 14 tests) en **5,2 s** [02], contre **32,1 s** pour le pipeline PySpark [03], dont l'essentiel en démarrage de la JVM | DuckDB en principal ; Spark gardé pour la vérification et le passage à l'échelle |
| Dossier de Parquet simple pour l'historique | Pas de versions ni d'écriture atomique ; Iceberg : 2 snapshots relus à l'identique [04] | Iceberg (catalogue SQL local) |

# 3. Qualité des données et traitements appliqués

| Problème constaté (audit `audit_qualite_duckdb.py`) | Lignes | Traitement |
|---|---|---|
| Fichiers du 3 déc. 8h20 à 8h50 : nom, commune et coordonnées vides (89 Kio au lieu de 194 Kio) ; ex. station 40001 sans nom au lieu de « Hôpital Mondor, Créteil » | **6 100** (4 × 1 525) | Réparés par jointure sur l'identifiant avec `dim_station` (version la plus récente de chaque station) ; colonne `meta_reparee` |
| Date d'actualisation antérieure au 3 déc. (capteur muet) | 402 | Marquées `is_stale`, exclues des indicateurs |
| Station hors service | 72 | Exclues des indicateurs |
| Capacité nulle (taux de remplissage indéfini) | 126 | Exclues des indicateurs |
| Export tronqué (17h10 le 3 déc., 76 Ko) | 1 fichier | Re-téléchargé automatiquement par le collecteur |

Les 14 tests dbt (unicité et non-nullité de `station_id`, intégrité référentielle relevés/référentiel,
valeurs `matin`/`soir`, test métier « mécaniques + électriques = disponibles ») passent : `PASS=18 ERROR=0`
[02]. Après réparation, plus aucune commune n'est nulle (27 450 lignes Silver) [03].

# 4. Résultats et vérification indépendante

| Fenêtre (stations actives, données à jour) | Relevés | Vélos / station | Remplissage | Stations vides | Stations pleines |
|---|---|---|---|---|---|
| Matin (3 et 4 déc.) | 18 030 | 13,0 (dont 5,1 électriques) | 40,4 % | 3,5 % | 1,7 % |
| Soir (3 déc.) | 9 018 | 12,6 (dont 4,7 électriques) | 38,9 % | **6,2 %** | **2,7 %** |

Le réseau n'a pas beaucoup moins de vélos le soir, mais il est **plus déséquilibré** : la part de stations
vides presque double et celle des stations pleines augmente de moitié ; 14 stations restent vides toute
l'heure du soir, contre 2 le matin. Les vélos quittent la proche banlieue nord et est (Saint-Ouen -25 pts,
Clichy -22, Ivry -17, Montreuil -15) et s'accumulent à l'ouest (Levallois +21, Neuilly +12, Boulogne +8),
ce qui évoque des trajets domicile-travail.

![Remplissage matin et soir des communes les plus équipées (table `gold_commune_fenetre`)](../figures/03_remplissage_par_commune.png){width=62%}

**Vérification indépendante.** La table `gold_commune_fenetre` produite par PySpark a été comparée à celle de
dbt + DuckDB par `EXCEPT` dans les deux sens : **138 lignes de chaque côté, 0 écart** [04]. Les chiffres
ci-dessus ont aussi été recalculés hors S3, à partir des CSV du dépôt, et coïncident (ex. Paris 38,98 % le
matin, 40,71 % le soir, comme en [03]). Iceberg : snapshot 1 = 18 300 lignes (3 déc.), snapshot 2 =
27 450 lignes (+4 déc.), relus par *time travel* [04].

**Limites.** Trois fenêtres d'une heure sur deux jours, dont un seul soir : les résultats décrivent ces
journées, pas une tendance. L'export CSV a 20 à 25 minutes de retard sur le terrain. 22 % des lignes ont des
métadonnées reconstruites (sûr pour le nom et la commune, moins pour une capacité modifiée). Le seuil
`is_stale` est une date fixe. Le catalogue Iceberg (SQLite dans `/tmp`) ne survit pas au service. La collecte
a été faite avec `collect_velib.py` lancé en local puis déposée sur S3 ; le CronJob Kubernetes (`k8s/`) est
prêt mais n'a pas servi à la collecte.

# 5. Avec un jeu de données 100 fois plus grand

100 fois plus de données, c'est environ 300 Mo de CSV et 2,7 millions de lignes, soit par exemple 1 800
relevés (un mois à raison de 60 par jour). **Collecte** : le CronJob deviendrait indispensable ; il faudrait
passer au flux GBFS, mis à jour chaque minute, et écrire directement en Parquet pour ne pas accumuler 1 800
petits fichiers. **Calcul** : DuckDB tiendrait encore sur un seul pod (environ 55 Mo de Parquet d'après notre
ratio de 81,6 %), mais relire tout le Bronze à chaque run deviendrait coûteux : il faudrait des modèles dbt
incrémentaux, partitionnés par date et fenêtre. Spark reste surdimensionné à cette taille ; il deviendrait
pertinent vers 1 000 fois, avec des exécuteurs lancés par le Spark Operator. **Stockage** : la table Iceberg
devrait être partitionnée par date, compactée régulièrement et enregistrée dans un catalogue partagé
(Polaris) plutôt que dans SQLite. **Résultats** : avec des semaines de données, week-ends compris, on
pourrait passer d'une description à des tendances (profils horaires par station, prévision des stations
vides) ; les écarts entre communes deviendraient statistiquement interprétables.

# Preuves d'exécution (dossier `evidence/`)

| Réf. | Capture | Contenu |
|---|---|---|
| [01] | `01_s3_raw_velib.png` | Upload et contenu S3 Bronze : 18 objets, 3,0 Mio (namespace `user-a-kessali-ece`, 6 déc. 2026) |
| [02] | `02_dbt_build_pass.png` | `dbt build` : 4 modèles, 14 tests, `PASS=18` (7 déc. 2026, 11h29 UTC) |
| [03] | `03_pyspark_run.png` | Pipeline PySpark 4.3 : 27 450 lignes, 6 100 réparées, Gold par commune (7 déc. 2026) |
| [04] | `04_iceberg_timetravel_verif.png` | Iceberg 2 snapshots, *time travel*, vérification croisée 0 écart (7 déc. 2026) |
| [05] | `05_s3_processed.png` | Contenu S3 des données traitées (`processed/`, `warehouse_iceberg/`, 8 déc. 2026) |
| [06] | `06_benchmark.png` | Sortie de `benchmark_csv_vs_parquet.py` (8 déc. 2026) |
| [07] | `07_s3_raw_velib_thibaud.png` | Reproduction, compte `user-t-darmon-ece` (9 déc. 2026) : upload Bronze, 18 fichiers |
| [08] | `08a/08b_dbt_build_thibaud.png` | Reproduction : `dbt build`, `PASS=18` |
| [09] | `09_benchmark_csv_parquet_thibaud.png` | Reproduction : benchmark CSV vs Parquet |
| [10] | `10a/10b_pyspark_run_thibaud.png` | Reproduction : PySpark, 27 450 lignes Silver, 6 100 réparées |
| [11] | `11_iceberg_verif_thibaud.png` | Reproduction : Iceberg 2 snapshots, vérification croisée 0 écart (16h13) |
| [12] | `12_s3_bucket_raw_processed_thibaud.png` | Reproduction : contenu du bucket, brut (`raw/`) et traité (`processed/`, `warehouse_iceberg/`) |

Les captures [07] à [12] montrent le pipeline rejoué de bout en bout sur un second compte Onyxia, à partir
du seul dépôt Git, en suivant `docs/REPRODUCTIBILITE.md` : mêmes résultats que le run de référence.

