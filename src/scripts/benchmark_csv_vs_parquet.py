import os
import time
import boto3
import duckdb

bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
endpoint = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
endpoint = endpoint.replace("https://", "").replace("http://", "")

session = boto3.Session(profile_name="default")
creds = session.get_credentials().get_frozen_credentials()
s3 = session.client("s3", endpoint_url=f"https://{endpoint}")

def prefix_size(prefix: str):
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    objs = resp.get("Contents", [])
    return len(objs), sum(o["Size"] for o in objs)

def new_duckdb():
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
    return con

# 1. Comparaison de stockage S3
n_csv, sz_csv = prefix_size("raw/velib/")
n_sil, sz_sil = prefix_size("processed/silver_dbt/")
n_gld, sz_gld = prefix_size("processed/gold_dbt/")

print("=== 1. STOCKAGE S3 : CSV (BRONZE) vs PARQUET (SILVER / GOLD) ===")
print(f"  Bronze CSV     ({n_csv:>2} fichiers) : {sz_csv:>10,} octets ({sz_csv/1e6:.3f} Mo)")
print(f"  Silver Parquet ({n_sil:>2} fichiers) : {sz_sil:>10,} octets ({sz_sil/1e6:.3f} Mo) | Gain : {(1 - sz_sil/sz_csv)*100:.1f}% (x{sz_csv/sz_sil:.1f})")
print(f"  Gold Parquet   ({n_gld:>2} fichiers) : {sz_gld:>10,} octets ({sz_gld/1e6:.3f} Mo)")

# 2. Benchmark temps de requête (connexions séparées, sans cache)
con_csv = new_duckdb()
t0 = time.perf_counter()
con_csv.execute(f"""
    SELECT
        regexp_extract(filename, '/(matin|soir)/', 1) AS fenetre,
        count(*) AS nb_releves,
        ROUND(AVG(try_cast("Nombre total vélos disponibles" AS INT)), 2) AS velos_moy
    FROM read_csv('s3://{bucket}/raw/velib/*/*/*.csv', delim=';', header=true, all_varchar=true, filename=true)
    GROUP BY 1
""").fetchall()
t_csv = time.perf_counter() - t0
con_csv.close()

con_pq = new_duckdb()
t0 = time.perf_counter()
con_pq.execute(f"""
    SELECT
        fenetre,
        count(*) AS nb_releves,
        ROUND(AVG(velos_disponibles), 2) AS velos_moy
    FROM read_parquet('s3://{bucket}/processed/silver_dbt/stg_velib_snapshots.parquet')
    GROUP BY 1
""").fetchall()
t_pq = time.perf_counter() - t0

print("\n=== 2. BENCHMARK REQUÊTE DUCKDB (SANS CACHE) ===")
print(f"  Lecture 18 CSV S3   : {t_csv:.3f} s")
print(f"  Lecture Parquet S3  : {t_pq:.3f} s (accélération x{t_csv/t_pq:.1f})")

# 3. Résultats métier : Matin vs Soir (global)
print("\n=== 3. COMPARAISON GLOBALE MATIN vs SOIR (STATIONS ACTIVES & NON PÉRIMÉES) ===")
res_global = con_pq.execute(f"""
    SELECT
        fenetre,
        count(*) AS nb_releves,
        ROUND(AVG(velos_disponibles), 2) AS velos_moy,
        ROUND(AVG(velos_mecaniques), 2) AS meca_moy,
        ROUND(AVG(velos_electriques), 2) AS elec_moy,
        ROUND(AVG(bornettes_libres), 2) AS bornettes_moy,
        ROUND(100.0 * SUM(velos_disponibles) / SUM(capacite), 2) AS taux_remplissage_pct,
        ROUND(100.0 * AVG(CASE WHEN velos_disponibles = 0 THEN 1.0 ELSE 0.0 END), 2) AS pct_vides,
        ROUND(100.0 * AVG(CASE WHEN bornettes_libres = 0 THEN 1.0 ELSE 0.0 END), 2) AS pct_pleines
    FROM read_parquet('s3://{bucket}/processed/silver_dbt/stg_velib_snapshots.parquet')
    WHERE est_en_fonctionnement = true AND NOT is_stale AND capacite > 0
    GROUP BY fenetre
    ORDER BY fenetre
""").fetchdf()
print(res_global.to_string(index=False))

# 4. Top 5 communes par nombre de stations (Matin vs Soir)
print("\n=== 4. TOP 5 COMMUNES (MATIN vs SOIR) ===")
res_comm = con_pq.execute(f"""
    SELECT commune, fenetre, nb_stations, velos_dispo_moy, taux_remplissage_pct, pct_stations_vides, pct_stations_pleines
    FROM read_parquet('s3://{bucket}/processed/gold_dbt/gold_commune_fenetre.parquet')
    ORDER BY nb_stations DESC, commune, fenetre
    LIMIT 10
""").fetchdf()
print(res_comm.to_string(index=False))

# 5. Top 5 stations les plus souvent vides
print("\n=== 5. TOP 5 STATIONS LES PLUS SOUVENT VIDES (SATURATION PÉNURIE) ===")
res_top = con_pq.execute(f"""
    SELECT station_id, nom_station, commune, fenetre, capacite, velos_dispo_moy, pct_vide, pct_pleine
    FROM read_parquet('s3://{bucket}/processed/gold_dbt/gold_top_saturation.parquet')
    LIMIT 5
""").fetchdf()
print(res_top.to_string(index=False))
con_pq.close()
