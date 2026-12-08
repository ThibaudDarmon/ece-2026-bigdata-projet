# Graphiques (tables Gold)

Générés par [`src/scripts/graphiques_gold.py`](../src/scripts/graphiques_gold.py).

```bash
# Depuis les Parquet Gold sur S3 (après run_dbt.sh, clés Onyxia valides)
uv run python src/scripts/graphiques_gold.py

# Sans S3 : reconstruit Silver/Gold en local avec le SQL des modèles dbt,
# à partir des CSV de collecteur-velib/donnees/ (ajoute le benchmark local)
uv run python src/scripts/graphiques_gold.py --source local
```

| Fichier | Contenu | Table Gold |
|---|---|---|
| `01_matin_vs_soir_global.png` | Taux de remplissage, % stations vides / pleines, matin vs soir | `gold_commune_fenetre` (agrégé, pondéré par relevés) |
| `02_types_velos_matin_soir.png` | Vélos mécaniques vs électriques disponibles par station | `gold_commune_fenetre` |
| `03_remplissage_par_commune.png` | Remplissage matin vs soir des 12 communes les plus équipées | `gold_commune_fenetre` |
| `04_top_stations_vides.png` | Top 10 des stations le plus souvent vides, par fenêtre | `gold_top_saturation` |
| `05_benchmark_csv_parquet_local.png` | Stockage et temps de requête CSV vs Parquet (mesure locale) | Silver (mode `--source local` uniquement) |

Attention : le matin couvre le 3 et le 4 décembre, le soir uniquement le 3 décembre.
Les PNG versionnés ici ont été produits avec `--source local`.
