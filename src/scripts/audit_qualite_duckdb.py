import os
import boto3
import duckdb

bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
endpoint = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
endpoint = endpoint.replace("https://", "").replace("http://", "")

session = boto3.Session(profile_name="default")
creds = session.get_credentials().get_frozen_credentials()

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"""
    CREATE SECRET onyxia_s3 (
        TYPE S3,
        KEY_ID '{creds.access_key}',
        SECRET '{creds.secret_key}',
        SESSION_TOKEN '{creds.token}',
        ENDPOINT '{endpoint}',
        REGION 'us-east-1',
        URL_STYLE 'path',
        USE_SSL true
    );
""")

raw_path = f"s3://{bucket}/raw/velib/*/*/*.csv"
print(f"Lecture S3 : {raw_path}\n")

con.execute(f"""
    CREATE VIEW raw_velib AS
    SELECT *
    FROM read_csv('{raw_path}', delim=';', header=true, all_varchar=true, filename=true)
""")

summary = con.execute("""
    SELECT
        count(*) AS total_lignes,
        count(DISTINCT filename) AS nb_fichiers,
        count(DISTINCT "Identifiant station") AS nb_stations_distinctes,
        count(*) FILTER (WHERE "Nom station" IS NULL OR trim("Nom station") = '') AS lignes_meta_manquantes,
        count(*) FILTER (WHERE "station_opening_hours" IS NULL OR trim("station_opening_hours") = '') AS opening_hours_vides,
        count(*) FILTER (WHERE "Station en fonctionnement" <> 'OUI') AS stations_hors_service,
        count(*) FILTER (WHERE try_cast("Capacité de la station" AS INT) = 0) AS capacite_zero,
        count(*) FILTER (
            WHERE try_cast("Capacité de la station" AS INT) IS NOT NULL
              AND (try_cast("Nombre bornettes libres" AS INT) + try_cast("Nombre total vélos disponibles" AS INT))
                  <> try_cast("Capacité de la station" AS INT)
        ) AS incoherences_capacite,
        count(*) FILTER (
            WHERE try_cast("Actualisation de la donnée" AS TIMESTAMPTZ) < TIMESTAMPTZ '2026-12-03 00:00:00+00'
        ) AS horodatages_perimes
    FROM raw_velib
""").fetchdf()

print("=== AUDIT QUALITÉ DES DONNÉES BRUTES (BRONZE) ===")
for col in summary.columns:
    print(f"  {col:<26} : {summary[col].iloc[0]}")

print("\n=== FICHIERS AVEC MÉTADONNÉES MANQUANTES ===")
corrupted = con.execute("""
    SELECT
        regexp_extract(filename, '[^/]+$') AS fichier,
        count(*) AS lignes,
        count(*) FILTER (WHERE "Nom station" IS NULL OR trim("Nom station") = '') AS sans_nom_ni_commune
    FROM raw_velib
    GROUP BY 1
    HAVING sans_nom_ni_commune > 0
    ORDER BY 1
""").fetchdf()
print(corrupted.to_string(index=False))
