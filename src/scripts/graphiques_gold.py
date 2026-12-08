"""Génère les graphiques PNG à partir des tables Gold (dbt + DuckDB).

Deux sources possibles :

* ``--source s3`` (défaut) : lit les Parquet Gold produits par ``run_dbt.sh``
  dans ``s3://$LAB_BUCKET_NAME/processed/gold_dbt/``. Identifiants S3 lus dans
  les variables AWS_* ou, à défaut, dans le profil boto3 ``default`` (Onyxia).
* ``--source local`` : reconstruit Silver et Gold en mémoire avec DuckDB à partir
  des CSV du repo (``collecteur-velib/donnees/``), en exécutant le SQL des
  modèles dbt tel quel (seuls ``ref()`` et le chemin S3 sont remplacés).
  Aucun accès réseau nécessaire.

Usage :
    uv run python src/scripts/graphiques_gold.py               # depuis S3
    uv run python src/scripts/graphiques_gold.py --source local
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import tempfile
import time
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

RACINE = Path(__file__).resolve().parents[2]
MODELES = RACINE / "src" / "dbt_velib" / "models"
DONNEES = RACINE / "collecteur-velib" / "donnees"
SORTIE_DEFAUT = RACINE / "figures"

# Palette : une couleur par fenêtre, toujours la même sur tous les graphiques.
COULEURS = {"matin": "#257de0", "soir": "#f47230"}
LIBELLES = {"matin": "Matin (8h-9h)", "soir": "Soir (17h-18h)"}
COULEUR_CSV, COULEUR_PARQUET = "#9c9c9c", "#00b894"
TEXTE, TEXTE_2, GRILLE = "#191919", "#666666", "#e6e6e6"

plt.rcParams.update({
    "font.size": 10,
    "axes.edgecolor": GRILLE,
    "axes.labelcolor": TEXTE_2,
    "axes.titlesize": 13,
    "axes.titleweight": "bold",
    "axes.titlecolor": TEXTE,
    "axes.titlelocation": "left",
    "xtick.color": TEXTE_2,
    "ytick.color": TEXTE_2,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "legend.frameon": False,
    "savefig.dpi": 150,
    "savefig.bbox": "tight",
})


# --------------------------------------------------------------------------- #
# Chargement des données Gold
# --------------------------------------------------------------------------- #
def connexion_s3() -> tuple[duckdb.DuckDBPyConnection, str]:
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not bucket:
        raise SystemExit("LAB_BUCKET_NAME (ou KUBERNETES_NAMESPACE) doit être défini.")
    endpoint = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
    endpoint = endpoint.replace("https://", "").replace("http://", "")
    key, secret, token = (os.environ.get(v) for v in
                          ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"))
    if not key:
        import boto3
        c = boto3.Session(profile_name="default").get_credentials().get_frozen_credentials()
        key, secret, token = c.access_key, c.secret_key, c.token
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE SECRET onyxia_s3 (
            TYPE S3, KEY_ID '{key}', SECRET '{secret}', SESSION_TOKEN '{token or ""}',
            ENDPOINT '{endpoint}', REGION 'us-east-1', URL_STYLE 'path', USE_SSL true
        );
    """)
    return con, bucket


def charger_depuis_s3() -> dict:
    con, bucket = connexion_s3()
    base = f"s3://{bucket}/processed/gold_dbt"
    return {
        "commune": con.sql(f"SELECT * FROM read_parquet('{base}/gold_commune_fenetre.parquet')").df(),
        "saturation": con.sql(f"SELECT * FROM read_parquet('{base}/gold_top_saturation.parquet')").df(),
        "benchmark": None,  # les chiffres S3 sont produits par benchmark_csv_vs_parquet.py
        "origine": f"s3://{bucket}/processed/gold_dbt/",
    }


def preparer_bronze_local(dossier: Path) -> Path:
    """Copie les CSV du repo dans l'arborescence attendue par les modèles :
    raw/velib/<date>/<fenetre>/velib_<horodatage>.csv (même schéma que sur S3)."""
    motif = re.compile(r"velib__(\d{4}-\d{2}-\d{2})__(matin|soir)__(velib_.+\.csv)$")
    raw = dossier / "raw" / "velib"
    n = 0
    for csv in sorted(DONNEES.glob("*/*.csv")):
        m = motif.search(csv.name)
        if not m:
            continue
        date, fenetre, nom = m.groups()
        cible = raw / date / fenetre / nom
        cible.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(csv, cible)
        n += 1
    if n == 0:
        raise SystemExit(f"Aucun CSV trouvé dans {DONNEES}")
    print(f"Bronze local : {n} CSV copiés dans {raw}")
    return raw


def sql_modele(nom: str, raw: Path) -> str:
    """Lit un modèle dbt et le rend exécutable sans dbt (ni S3)."""
    chemin = next(MODELES.rglob(f"{nom}.sql"))
    sql = chemin.read_text(encoding="utf-8")
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{\s*ref\('(\w+)'\)\s*\}\}", r"\1", sql)
    sql = re.sub(r"'s3://\{\{[^}]*\}\}/raw/velib/\*/\*/\*\.csv'",
                 f"'{raw.as_posix()}/*/*/*.csv'", sql)
    if "{{" in sql:
        raise RuntimeError(f"Jinja non résolu dans {chemin}")
    return sql


def charger_en_local() -> dict:
    tmp = Path(tempfile.mkdtemp(prefix="velib_gold_"))
    raw = preparer_bronze_local(tmp)
    con = duckdb.connect()
    for nom in ("dim_station", "stg_velib_snapshots", "gold_commune_fenetre", "gold_top_saturation"):
        con.execute(f"CREATE TABLE {nom} AS {sql_modele(nom, raw)}")
        print(f"  {nom:<22} {con.execute(f'SELECT count(*) FROM {nom}').fetchall()[0][0]:>7} lignes")

    # Mini-benchmark local CSV vs Parquet (mêmes requêtes que benchmark_csv_vs_parquet.py)
    pq = tmp / "stg_velib_snapshots.parquet"
    con.execute(f"COPY stg_velib_snapshots TO '{pq.as_posix()}' (FORMAT parquet)")
    taille_csv = sum(f.stat().st_size for f in raw.rglob("*.csv"))
    taille_pq = pq.stat().st_size

    def chrono(requete: str, repetitions: int = 5) -> float:
        temps = []
        for _ in range(repetitions):
            c = duckdb.connect()
            t0 = time.perf_counter()
            c.execute(requete).fetchall()
            temps.append(time.perf_counter() - t0)
            c.close()
        return sorted(temps)[len(temps) // 2]  # médiane

    t_csv = chrono(f"""
        SELECT regexp_extract(filename, '/(matin|soir)/', 1) AS fenetre, count(*),
               AVG(try_cast("Nombre total vélos disponibles" AS INT))
        FROM read_csv('{raw.as_posix()}/*/*/*.csv', delim=';', header=true,
                      all_varchar=true, filename=true)
        GROUP BY 1""")
    t_pq = chrono(f"""
        SELECT fenetre, count(*), AVG(velos_disponibles)
        FROM read_parquet('{pq.as_posix()}') GROUP BY 1""")

    data = {
        "commune": con.sql("SELECT * FROM gold_commune_fenetre").df(),
        "saturation": con.sql("SELECT * FROM gold_top_saturation").df(),
        "benchmark": {"taille_csv": taille_csv, "taille_pq": taille_pq, "t_csv": t_csv, "t_pq": t_pq},
        "origine": "reconstruction locale depuis collecteur-velib/donnees/",
    }
    shutil.rmtree(tmp, ignore_errors=True)
    return data


# --------------------------------------------------------------------------- #
# Graphiques
# --------------------------------------------------------------------------- #
def sous_titre(ax, texte: str) -> None:
    ax.text(0, 1.02, texte, transform=ax.transAxes, color=TEXTE_2, fontsize=9, va="bottom")


def source(fig, origine: str) -> None:
    fig.text(0.01, -0.02, f"Source : Vélib' Métropole (opendata.paris.fr), 3-4 déc. 2026. "
             f"Tables Gold : {origine}", color=TEXTE_2, fontsize=7.5)


def agreger_global(commune: pd.DataFrame) -> pd.DataFrame:
    """Recompose les indicateurs globaux à partir de gold_commune_fenetre
    (moyennes pondérées par le nombre de relevés)."""
    d = commune.copy()
    n = d["nb_releves"]
    d["velos"] = d["velos_dispo_moy"] * n
    d["cap"] = d["capacite_moy"] * n
    d["meca"] = d["velos_meca_moy"] * n
    d["elec"] = d["velos_elec_moy"] * n
    d["vides"] = d["pct_stations_vides"] * n
    d["pleines"] = d["pct_stations_pleines"] * n
    g = d.groupby("fenetre")[["nb_releves", "velos", "cap", "meca", "elec", "vides", "pleines"]].sum()
    return pd.DataFrame({
        "taux_remplissage_pct": 100 * g["velos"] / g["cap"],
        "pct_vides": g["vides"] / g["nb_releves"],
        "pct_pleines": g["pleines"] / g["nb_releves"],
        "meca_moy": g["meca"] / g["nb_releves"],
        "elec_moy": g["elec"] / g["nb_releves"],
        "nb_releves": g["nb_releves"],
    }).reindex(["matin", "soir"])


def barres_groupees(ax, categories, valeurs_par_fenetre, fmt="{:.1f} %"):
    largeur = 0.38
    x = range(len(categories))
    for i, fen in enumerate(["matin", "soir"]):
        pos = [xi + (i - 0.5) * (largeur + 0.02) for xi in x]
        barres = ax.bar(pos, valeurs_par_fenetre[fen], largeur, color=COULEURS[fen], label=LIBELLES[fen])
        ax.bar_label(barres, labels=[fmt.format(v) for v in valeurs_par_fenetre[fen]],
                     padding=3, fontsize=9, color=TEXTE)
    ax.set_xticks(list(x), categories)
    ax.yaxis.grid(True, color=GRILLE)
    ax.set_axisbelow(True)
    ax.tick_params(axis="x", length=0)


def fig_matin_vs_soir(data, sortie: Path) -> Path:
    g = agreger_global(data["commune"])
    fig, ax = plt.subplots(figsize=(8, 4.8))
    categories = ["Taux de remplissage", "Stations vides", "Stations pleines"]
    vals = {f: [g.loc[f, "taux_remplissage_pct"], g.loc[f, "pct_vides"], g.loc[f, "pct_pleines"]]
            for f in ("matin", "soir")}
    barres_groupees(ax, categories, vals)
    ax.set_ylabel("% des relevés (stations actives)")
    ax.set_title("Matin vs soir : remplissage et saturation du réseau", pad=22)
    n_m = f"{int(g.loc['matin', 'nb_releves']):,}".replace(",", " ")
    n_s = f"{int(g.loc['soir', 'nb_releves']):,}".replace(",", " ")
    sous_titre(ax, f"{n_m} relevés le matin (3 et 4 déc.), {n_s} le soir (3 déc. seulement)")
    ax.legend(loc="upper right")
    source(fig, data["origine"])
    chemin = sortie / "01_matin_vs_soir_global.png"
    fig.savefig(chemin)
    plt.close(fig)
    return chemin


def fig_types_velos(data, sortie: Path) -> Path:
    g = agreger_global(data["commune"])
    fig, ax = plt.subplots(figsize=(8, 4.5))
    vals = {f: [g.loc[f, "meca_moy"], g.loc[f, "elec_moy"]] for f in ("matin", "soir")}
    barres_groupees(ax, ["Vélos mécaniques", "Vélos électriques"], vals, fmt="{:.2f}")
    ax.set_ylabel("Vélos disponibles par station (moyenne)")
    ax.set_title("Vélos mécaniques vs électriques disponibles", pad=22)
    sous_titre(ax, "Moyenne par station et par relevé, stations actives")
    ax.legend(loc="upper right")
    source(fig, data["origine"])
    chemin = sortie / "02_types_velos_matin_soir.png"
    fig.savefig(chemin)
    plt.close(fig)
    return chemin


def fig_communes(data, sortie: Path, n: int = 12) -> Path:
    c = data["commune"]
    p = c.pivot_table(index="commune", columns="fenetre", values="taux_remplissage_pct")
    stations = c.groupby("commune")["nb_stations"].max()
    p = p.dropna().join(stations)
    p = p.sort_values("nb_stations", ascending=False).head(n)
    p = p.sort_values("matin")  # tri pour lecture de haut en bas
    fig, ax = plt.subplots(figsize=(8.5, 0.42 * len(p) + 1.6))
    y = range(len(p))
    ax.hlines(y, p[["matin", "soir"]].min(axis=1), p[["matin", "soir"]].max(axis=1),
              color="#c9c9c9", lw=2, zorder=1)
    for fen in ("matin", "soir"):
        ax.scatter(p[fen], y, s=60, color=COULEURS[fen], label=LIBELLES[fen], zorder=2,
                   edgecolor="white", linewidth=1.5)
    labels = [f"{com}  ({int(ns)} st.)" for com, ns in zip(p.index, p["nb_stations"])]
    ax.set_yticks(list(y), labels)
    ax.tick_params(axis="y", length=0)
    ax.xaxis.grid(True, color=GRILLE)
    ax.set_axisbelow(True)
    ax.set_xlabel("Taux de remplissage (% de la capacité occupée par des vélos)")
    ax.set_title(f"Remplissage matin vs soir, {n} communes les plus équipées", pad=22)
    sous_titre(ax, "Un écart important signale des flux domicile-travail (matin : 3 et 4 déc., soir : 3 déc.)")
    ax.legend(loc="lower right")
    source(fig, data["origine"])
    chemin = sortie / "03_remplissage_par_commune.png"
    fig.savefig(chemin)
    plt.close(fig)
    return chemin


def fig_stations_vides(data, sortie: Path, n: int = 10) -> Path:
    s = data["saturation"]
    fig, axes = plt.subplots(1, 2, figsize=(12, 0.4 * n + 1.8))
    for ax, fen in zip(axes, ("matin", "soir")):
        top = (s[s["fenetre"] == fen]
               .sort_values(["pct_vide", "nb_releves", "capacite"], ascending=False)
               .head(n).iloc[::-1])
        noms = [f"{nom[:32]} ({com})" if com != "Paris" else nom[:40]
                for nom, com in zip(top["nom_station"], top["commune"])]
        barres = ax.barh(noms, top["pct_vide"], color=COULEURS[fen], height=0.65)
        ax.bar_label(barres, labels=[f"{v:.0f} %" for v in top["pct_vide"]],
                     padding=3, fontsize=8.5, color=TEXTE)
        ax.set_xlim(0, 115)
        ax.set_xticks([0, 25, 50, 75, 100])
        ax.xaxis.grid(True, color=GRILLE)
        ax.set_axisbelow(True)
        ax.tick_params(axis="y", length=0, labelsize=8.5)
        ax.set_title(LIBELLES[fen], fontsize=11)
        ax.set_xlabel("% des relevés où la station est vide")
    fig.suptitle(f"Top {n} des stations le plus souvent vides "
                 f"(jusqu’à 12 relevés par station le matin, 6 le soir)", x=0.01, ha="left",
                 fontsize=13, fontweight="bold", color=TEXTE)
    fig.tight_layout()
    source(fig, data["origine"])
    chemin = sortie / "04_top_stations_vides.png"
    fig.savefig(chemin)
    plt.close(fig)
    return chemin


def fig_benchmark(data, sortie: Path) -> Path | None:
    b = data["benchmark"]
    if b is None:
        return None
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.6))
    for ax, (titre, csv, pq, unite, fmt) in zip(axes, [
        ("Stockage", b["taille_csv"] / 1e6, b["taille_pq"] / 1e6, "Mo", "{:.2f} Mo"),
        ("Temps de requête (médiane de 5)", b["t_csv"] * 1000, b["t_pq"] * 1000, "ms", "{:.0f} ms"),
    ]):
        barres = ax.barh(["Parquet (Silver)", "CSV (Bronze)"], [pq, csv],
                         color=[COULEUR_PARQUET, COULEUR_CSV], height=0.6)
        ax.bar_label(barres, labels=[fmt.format(pq), fmt.format(csv)], padding=3, fontsize=9)
        ax.set_xlim(0, csv * 1.25)
        ax.set_title(f"{titre} : ÷{csv / pq:.1f}", fontsize=11)
        ax.set_xlabel(unite)
        ax.tick_params(axis="y", length=0)
        ax.xaxis.grid(True, color=GRILLE)
        ax.set_axisbelow(True)
    fig.suptitle("CSV vs Parquet, mesuré en local avec DuckDB", x=0.01, ha="left",
                 fontsize=13, fontweight="bold", color=TEXTE)
    fig.tight_layout()
    fig.text(0.01, -0.03, "Même requête d'agrégation matin/soir. Les chiffres sur S3 "
             "(-81,6 % de stockage, x21) viennent de benchmark_csv_vs_parquet.py.",
             color=TEXTE_2, fontsize=7.5)
    chemin = sortie / "05_benchmark_csv_parquet_local.png"
    fig.savefig(chemin)
    plt.close(fig)
    return chemin


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--source", choices=["s3", "local"], default="s3")
    parser.add_argument("--sortie", type=Path, default=SORTIE_DEFAUT)
    args = parser.parse_args()

    data = charger_depuis_s3() if args.source == "s3" else charger_en_local()
    args.sortie.mkdir(parents=True, exist_ok=True)

    g = agreger_global(data["commune"])
    print("\nIndicateurs globaux (depuis gold_commune_fenetre) :")
    print(g.round(2).to_string())

    for f in (fig_matin_vs_soir, fig_types_velos, fig_communes, fig_stations_vides, fig_benchmark):
        chemin = f(data, args.sortie)
        if chemin:
            print(f"  -> {chemin.relative_to(RACINE) if chemin.is_relative_to(RACINE) else chemin}")


if __name__ == "__main__":
    main()
