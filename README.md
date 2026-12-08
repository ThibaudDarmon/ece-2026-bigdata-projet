# Projet Big Data ECE 2026 : les Vélib au fil du temps

Étude de l'évolution de la disponibilité des stations Vélib' Métropole entre le matin (8h-9h) et le soir (17h-18h).

## Contenu

- [`collecteur-velib/`](collecteur-velib/) : script Python + CronJob Kubernetes qui collecte 12 snapshots
  de la disponibilité temps réel (source : [data.gouv.fr](https://www.data.gouv.fr/datasets/velib-velos-et-bornes-disponibilite-temps-reel))
  et les dépose sur S3. Voir son [README](collecteur-velib/README.md).
- [`docs/REPRODUCTIBILITE.md`](docs/REPRODUCTIBILITE.md) : procédure pas à pas pour rejouer tout le pipeline
  (dbt + DuckDB, benchmark, PySpark, Iceberg) sur un autre compte Onyxia, avec les captures à prendre.
- [`k8s/`](k8s/) : manifests Kubernetes du pipeline complet (ConfigMap, Secret modèle, CronJob de collecte,
  Jobs dbt, PySpark et Iceberg, variante Spark Operator). Voir son [README](k8s/README.md).

## Données

Licence ODbL, © Smovengo / Syndicat Autolib' Vélib' Métropole, via opendata.paris.fr.
