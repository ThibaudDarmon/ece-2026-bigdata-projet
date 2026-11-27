# Projet Big Data ECE 2026 : les Vélib au fil du temps

Étude de l'évolution de la disponibilité des stations Vélib' Métropole entre le matin (8h-9h) et le soir (17h-18h).

## Contenu

- [`collecteur-velib/`](collecteur-velib/) : script Python + CronJob Kubernetes qui collecte 12 snapshots
  de la disponibilité temps réel (source : [data.gouv.fr](https://www.data.gouv.fr/datasets/velib-velos-et-bornes-disponibilite-temps-reel))
  et les dépose sur S3. Voir son [README](collecteur-velib/README.md).

## Données

Licence ODbL, © Smovengo / Syndicat Autolib' Vélib' Métropole, via opendata.paris.fr.
