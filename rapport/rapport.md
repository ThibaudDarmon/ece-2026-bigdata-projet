---
title: "Les Vélib au fil du temps : disponibilité des stations le matin et le soir"
subtitle: "Projet Big Data, ECE 2026"
author: "Thibaud Darmon, Arys Kessali"
date: "Décembre 2026"
lang: fr
---

# Résumé

Nous avons collecté 18 instantanés de la disponibilité des 1 525 stations Vélib' Métropole
(3 décembre matin et soir, 4 décembre matin), soit 27 450 relevés. Ces données sont rangées sur S3 selon une
architecture médaillon (Bronze, Silver, Gold) et transformées deux fois, avec **dbt + DuckDB** puis avec
**PySpark 4.3** ; les deux chaînes donnent des tables Gold identiques (0 écart sur 138 lignes). Le passage du
CSV au Parquet réduit le stockage de **81,6 %** et rend les requêtes **21 fois plus rapides**. Une table
**Apache Iceberg** à deux snapshots illustre le chargement incrémental et le *time travel*.

Côté métier, le réseau n'est pas globalement plus vide le soir (taux de remplissage 40,4 % le matin contre
38,9 % le soir), mais **les stations vides sont presque deux fois plus fréquentes le soir** (6,2 % contre
3,5 %). Le soir, les vélos quittent la proche banlieue nord et est (Saint-Ouen, Clichy, Montreuil) et
s'accumulent à l'ouest (Levallois-Perret, Neuilly-sur-Seine, Boulogne-Billancourt).

# 1. Problématique et objectifs

Un système de vélos en libre-service se déséquilibre au fil de la journée : certaines stations se vident,
d'autres saturent, ce qui oblige l'opérateur à redistribuer les vélos par camion. La question posée est :
**comment la disponibilité des stations Vélib' évolue-t-elle entre l'heure de pointe du matin (8h-9h) et
celle du soir (17h-18h), et où les déséquilibres sont-ils les plus marqués ?**

Objectifs techniques du projet :

- collecter des données temps réel de façon automatisée et planifiée (Kubernetes) ;
- les stocker sur un stockage objet S3 selon une architecture médaillon ;
- nettoyer et agréger les données avec des tests de qualité (dbt) ;
- comparer deux moteurs (DuckDB et Spark) et deux formats (CSV et Parquet) ;
- mettre en œuvre un format de table ouvert (Apache Iceberg).

# 2. Données

## 2.1 Sources

| Source | Contenu | Usage |
|---|---|---|
| opendata.paris.fr, jeu « Vélib - Disponibilité temps réel » (référencé sur data.gouv.fr) | CSV `;`, une ligne par station : capacité, vélos mécaniques et électriques, bornettes libres, date d'actualisation, coordonnées, commune | Source principale (Bronze) |
| Flux GBFS officiel Smovengo (`station_status.json`, `station_information.json`) | JSON mis à jour chaque minute | Collecte complémentaire, conservée dans `collecteur-velib/donnees-gbfs/` |

Licence ODbL, © Smovengo / Syndicat Autolib' Vélib' Métropole.

## 2.2 Plan de collecte

Un instantané toutes les 10 minutes pendant deux fenêtres d'une heure :

| Jour | Fenêtre | Heures (Paris) | Fichiers |
|---|---|---|---|
| Jeudi 3 décembre 2026 | matin | 8h00 à 8h50 | 6 |
| Jeudi 3 décembre 2026 | soir | 17h00 à 17h50 | 6 |
| Vendredi 4 décembre 2026 | matin | 8h00 à 8h50 | 6 |

Total : 18 fichiers CSV, 1 525 stations chacun, 27 450 lignes, 3,0 Mio. Les fichiers sont nommés
`velib/<date>/<matin|soir>/velib_<date>T<hh-mm>.csv` : la date et la fenêtre sont donc lisibles dans le
chemin, ce qui sert de partitionnement naturel.

## 2.3 Qualité des données brutes

L'audit Bronze (`audit_qualite_duckdb.py`) a révélé trois problèmes :

1. **Métadonnées manquantes** : les 4 fichiers du 3 décembre de 8h20 à 8h50 (environ 89 Kio au lieu de
   194 Kio) n'ont ni nom de station, ni commune, ni coordonnées. Cela représente **6 100 lignes**. Les
   compteurs de vélos, eux, sont présents.
2. **Relevés périmés** : 402 lignes ont une date d'actualisation antérieure au 3 décembre (stations
   dont le capteur ne remonte plus). Elles sont marquées `is_stale` et exclues des indicateurs.
3. **Stations hors service ou sans capacité** : 72 relevés de stations « non en fonctionnement » et 126 relevés
   de capacité nulle, également exclus.

Par ailleurs, l'export opendata.paris.fr est rafraîchi avec 20 à 25 minutes de retard, si bien que deux
instantanés successifs peuvent se ressembler.

# 3. Architecture

![Architecture médaillon du projet](architecture.svg){width=100%}

| Couche | Emplacement S3 | Contenu |
|---|---|---|
| Bronze | `raw/velib/<date>/<fenetre>/*.csv` | Les 18 CSV, sans modification |
| Silver | `processed/silver_dbt/` et `processed/silver_spark/` | `dim_station` (référentiel des 1 525 stations) et `stg_velib_snapshots` (relevés typés, réparés, enrichis) |
| Gold | `processed/gold_dbt/` et `processed/gold_spark/` | `gold_commune_fenetre` et `gold_top_saturation` |
| Iceberg | `warehouse_iceberg/velib/silver_velib_snapshots` | Table Silver au format Iceberg, 2 snapshots |

L'ensemble tourne sur la plateforme **Onyxia** de l'école : service VSCode-PySpark (Python 3.14, Spark 4.3,
Java 21) dans un namespace Kubernetes personnel, stockage S3 compatible (SeaweedFS). Les identifiants S3 sont
temporaires et relus à chaque exécution depuis le profil AWS de la session.

# 4. Collecte et ingestion (Bronze)

Le collecteur (`collecteur-velib/collect_velib.py`) télécharge un instantané et le dépose sur S3 ; une
exécution produit un fichier. Il est planifié par un **CronJob Kubernetes** :

- `schedule: "0-50/10 8,17 ..."` avec `timeZone: Europe/Paris`, pour suivre l'heure de Paris et non l'UTC ;
- `concurrencyPolicy: Forbid` et `activeDeadlineSeconds: 240` pour éviter les exécutions qui se chevauchent ;
- un plafond `MAX_FILES=12` vérifié sur S3 avant chaque téléchargement, pour ne jamais dépasser le plan ;
- les identifiants S3 viennent d'un **Secret**, le script d'une **ConfigMap**.

Les fichiers collectés ont ensuite été déposés dans le bucket de travail par `upload_raw_s3.sh`
(capture `evidence/01_s3_raw_velib.png` : 18 objets, 3,0 Mio).

# 5. Transformation avec dbt et DuckDB (Silver et Gold)

DuckDB lit directement les CSV sur S3 (extension `httpfs`) et dbt écrit chaque modèle en Parquet sur S3
(matérialisation `external`).

**`dim_station`** construit le référentiel à partir des lignes complètes : pour chaque station, la version la
plus récente du nom, de la capacité, des coordonnées et de la commune.

**`stg_velib_snapshots`** type les colonnes, extrait la date, la fenêtre et l'heure du chemin du fichier, puis
**répare les 6 100 lignes incomplètes** par jointure sur l'identifiant de station avec `dim_station`
(`COALESCE` entre la valeur brute et la valeur du référentiel). Il ajoute les indicateurs `meta_reparee`,
`is_stale`, `ecart_capacite` et `taux_remplissage`.

**Gold** : `gold_commune_fenetre` agrège par commune et fenêtre (vélos moyens, taux de remplissage, part de
stations vides et pleines) ; `gold_top_saturation` classe les stations par fréquence de pénurie.

**Tests de qualité** : 14 tests dbt, dont l'unicité et la non-nullité de `station_id`, l'intégrité
référentielle entre relevés et référentiel, les valeurs acceptées de `fenetre`, et un test métier
personnalisé vérifiant que vélos mécaniques + électriques = vélos disponibles. Résultat :
`PASS=18 WARN=0 ERROR=0` en 5,2 secondes (capture `evidence/02_dbt_build_pass.png`).

# 6. Benchmark CSV contre Parquet

| Mesure | CSV (Bronze) | Parquet (Silver) | Gain |
|---|---|---|---|
| Stockage sur S3 | 18 fichiers, 3,0 Mio | 1 fichier | **-81,6 %** |
| Requête d'agrégation Matin/Soir (DuckDB, sans cache) | lecture des 18 CSV | lecture du Parquet | **21× plus rapide** |

Le Parquet est colonnaire et compressé : une requête ne lit que les colonnes utiles, et les types sont
déjà résolus (pas de conversion texte vers nombre à chaque lecture). Il évite aussi 18 requêtes HTTP vers
S3 au profit d'une seule. *(Script : `benchmark_csv_vs_parquet.py`.)*

# 7. Même pipeline en PySpark, et Apache Iceberg

## 7.1 PySpark 4.3

`pipeline_pyspark.py` refait la chaîne Bronze vers Gold avec l'API DataFrame de Spark : même référentiel
(fenêtre `row_number` sur la date d'actualisation), même réparation, même agrégat. La couche Silver est
écrite en Parquet **partitionné par `date_collecte` et `fenetre`**. Résultat : 27 450 lignes Silver,
6 100 réparées, 0 commune nulle restante, en 32 secondes (capture `evidence/03_pyspark_run.png`).

## 7.2 Vérification croisée

Les deux tables `gold_commune_fenetre` (DuckDB et PySpark) ont été comparées par `EXCEPT` dans les deux sens :
**138 lignes de chaque côté, 0 écart**. Les deux implémentations sont donc équivalentes.

## 7.3 Apache Iceberg et time travel

La couche Silver est chargée dans une table Iceberg (`velib.silver_velib_snapshots`, catalogue SQL, données
sur S3) en deux temps, pour simuler une ingestion incrémentale :

| Snapshot | Opération | Lignes ajoutées | Total |
|---|---|---|---|
| 1 | append, 3 décembre (matin + soir) | 18 300 | 18 300 |
| 2 | append, 4 décembre (matin) | 9 150 | 27 450 |

Une lecture « à l'instant du snapshot 1 » renvoie bien 18 300 lignes, et le snapshot 2 en renvoie 27 450
(capture `evidence/04_iceberg_timetravel_verif.png`). Iceberg apporte ainsi l'historique des versions, des
écritures atomiques et la possibilité de revenir en arrière, ce qu'un simple dossier de Parquet n'offre pas.

# 8. Résultats : le matin contre le soir

Les indicateurs portent sur les stations en service, de capacité non nulle, et dont les données sont à jour.

## 8.1 Vue d'ensemble

| Fenêtre | Relevés | Vélos dispo. moyens | dont mécaniques | dont électriques | Bornettes libres | Taux de remplissage | Stations vides | Stations pleines |
|---|---|---|---|---|---|---|---|---|
| Matin (3 et 4 déc.) | 18 030 | 13,0 | 7,9 | 5,1 | 18,4 | 40,4 % | 3,5 % | 1,7 % |
| Soir (3 déc.) | 9 018 | 12,6 | 7,8 | 4,7 | 19,0 | 38,9 % | 6,2 % | 2,7 % |

Le nombre de vélos en station varie peu (environ 13 vélos par station), car une grande partie de la flotte
reste à quai. En revanche, **les situations de pénurie augmentent nettement le soir** : la part de stations
vides passe de 3,5 % à 6,2 %, et celle des stations pleines de 1,7 % à 2,7 %. Le soir, le réseau est donc plus
déséquilibré : plus de stations à zéro vélo et plus de stations sans place pour rendre un vélo. Les vélos
électriques baissent davantage que les mécaniques (-8 % contre -1 %), signe qu'ils sont les plus demandés.

Le soir du 3 décembre, 14 stations sont restées vides pendant toute l'heure (contre 2 sur les matins), par
exemple « Square de la rue Pixérécourt » (Paris 20e, 45 places) ou « Ordener - Poissonniers » (Paris 18e).

::: placeholder
Graphique à intégrer : taux de remplissage et part de stations vides, matin contre soir (`figures/`).
:::

## 8.2 Par commune

| Commune | Stations | Remplissage matin | Remplissage soir | Évolution |
|---|---|---|---|---|
| Paris | 982 | 39,0 % | 40,7 % | +1,7 pt |
| Boulogne-Billancourt | 30 | 58,2 % | 65,9 % | +7,7 pts |
| Levallois-Perret | 11 | 41,3 % | 62,3 % | +21,1 pts |
| Neuilly-sur-Seine | 13 | 46,5 % | 58,4 % | +11,9 pts |
| Montreuil | 23 | 24,1 % | 9,5 % | -14,6 pts |
| Ivry-sur-Seine | 18 | 47,6 % | 30,8 % | -16,8 pts |
| Clichy | 13 | 62,1 % | 39,7 % | -22,4 pts |
| Saint-Ouen-sur-Seine | 11 | 57,2 % | 32,2 % | -25,1 pts |

*(Communes d'au moins 10 stations.)* Le soir, les vélos quittent les communes résidentielles du nord et de
l'est (Saint-Ouen, Clichy, Montreuil, Ivry) et s'accumulent dans les communes de l'ouest, riches en bureaux
(Levallois, Neuilly, Boulogne). Cela ressemble à des trajets domicile-travail, mais nos données ne
permettent pas de le démontrer : il faudrait davantage de jours, et idéalement un matin et un soir du même
jour pour chacun.

::: placeholder
Graphique à intégrer : évolution du taux de remplissage par commune (`figures/`).
:::

# 9. Déploiement Kubernetes

*(Section à compléter avec les manifests du dossier `k8s/` une fois finalisés.)*

Le dossier `k8s/` contient déjà le CronJob de collecte et le modèle de Secret S3 décrits en section 4.
Les manifests du traitement (ConfigMap des chemins Bronze/Silver/Gold, Job de transformation) et leur
validation seront décrits ici.

# 10. Reproductibilité

Le dépôt GitHub contient le code, les données brutes et les dépendances figées (`pyproject.toml`, `uv.lock`).
Sur un service VSCode-PySpark Onyxia, six commandes rejouent toute la chaîne (voir le README) ; le bucket est
déduit du namespace Kubernetes, sans modification du code.

*(À compléter : run sur le compte de Thibaud Darmon, avec captures.)*

# 11. Limites et pistes d'amélioration

- **Échantillon réduit** : 3 fenêtres d'une heure sur 2 jours de semaine, dont un seul soir. Les résultats
  décrivent ces journées, ils ne mesurent pas une tendance. Une collecte sur plusieurs semaines, week-ends
  compris, serait nécessaire.
- **Fraîcheur de la source** : l'export CSV a 20 à 25 minutes de retard ; le flux GBFS (mis à jour chaque
  minute), déjà collecté en parallèle, pourrait le remplacer.
- **Données réparées** : 22 % des lignes ont des métadonnées reconstruites. La réparation est sûre pour le
  nom et la commune (identifiant stable), moins pour la capacité si une station a été modifiée.
- **Catalogue Iceberg local** : le catalogue SQLite vit dans `/tmp` ; un catalogue partagé (Polaris, REST)
  serait nécessaire en production.
- **Orchestration** : les étapes sont lancées à la main ; un orchestrateur (Airflow, Argo) ou un Job
  Kubernetes par étape automatiserait la chaîne de bout en bout.

# 12. Conclusion

Le projet met en place une chaîne de données complète, de la collecte planifiée sur Kubernetes jusqu'à des
tables Gold testées, avec deux moteurs dont les résultats concordent exactement. Le passage au Parquet et à
Iceberg montre l'intérêt des formats analytiques : moins de stockage, des requêtes plus rapides et un
historique des versions. Sur le fond, le réseau Vélib' n'a pas moins de vélos le soir, mais il est plus
déséquilibré : davantage de stations vides et pleines, avec un mouvement des vélos du nord-est vers l'ouest.

# Annexe : preuves d'exécution

![Upload des 18 CSV sur S3 (Bronze)](../evidence/01_s3_raw_velib.png){width=75%}

![dbt build : 4 modèles, 14 tests, PASS=18](../evidence/02_dbt_build_pass.png){width=70%}

![Pipeline PySpark 4.3](../evidence/03_pyspark_run.png){width=100%}

![Iceberg : 2 snapshots, time travel et vérification croisée](../evidence/04_iceberg_timetravel_verif.png){width=100%}
