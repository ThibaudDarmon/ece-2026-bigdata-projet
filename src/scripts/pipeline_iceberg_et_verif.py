import os
import boto3
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog

bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
endpoint_raw = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
endpoint_host = endpoint_raw.replace("https://", "").replace("http://", "")
endpoint_url = f"https://{endpoint_host}"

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
        ENDPOINT '{endpoint_host}',
        REGION 'us-east-1',
        URL_STYLE 'path',
        USE_SSL true
    );
""")

print("=== 1. CRÉATION DE LA TABLE APACHE ICEBERG SUR S3 (2 SNAPSHOTS) ===")
db_path = "/tmp/iceberg_catalog.db"
if os.path.exists(db_path):
    os.remove(db_path)

catalog = SqlCatalog(
    "lakehouse",
    **{
        "uri": f"sqlite:///{db_path}",
        "warehouse": f"s3://{bucket}/warehouse_iceberg",
        "s3.endpoint": endpoint_url,
        "s3.access-key-id": creds.access_key,
        "s3.secret-access-key": creds.secret_key,
        "s3.session-token": creds.token,
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
    },
)
catalog.create_namespace_if_not_exists("velib")

# Lecture de la couche Silver produite par PySpark
arrow_silver = con.sql(f"""
    SELECT
        station_id, nom_station, est_en_fonctionnement, capacite,
        bornettes_libres, velos_disponibles, velos_mecaniques, velos_electriques,
        paiement_cb, retour_possible, latitude, longitude,
        commune, code_insee, CAST(date_collecte AS VARCHAR) AS date_collecte, fenetre, fichier_source,
        meta_reparee, is_stale, ecart_capacite
    FROM read_parquet('s3://{bucket}/processed/silver_spark/stg_velib_snapshots/*/*/*.parquet', hive_partitioning=true)
""").to_arrow_table()

j1 = arrow_silver.filter(pc.equal(arrow_silver["date_collecte"], "2026-12-03"))
j2 = arrow_silver.filter(pc.equal(arrow_silver["date_collecte"], "2026-12-04"))

tbl = catalog.create_table("velib.silver_velib_snapshots", schema=arrow_silver.schema)
tbl.append(j1)  # Snapshot 1 : 03/12/2026 (matin + soir)
tbl.append(j2)  # Snapshot 2 : ajout incrémental 04/12/2026 (matin)

snaps = tbl.snapshots()
print(f"Nombre de snapshots Iceberg : {len(snaps)}")
for idx, s in enumerate(snaps, 1):
    added = s.summary.get("added-records", "?") if s.summary else "?"
    total = s.summary.get("total-records", "?") if s.summary else "?"
    print(f"  Snapshot {idx} | id={s.snapshot_id} | op={s.summary.operation.value} | +{added} lignes -> total={total}")

# Time Travel Iceberg
cnt_s1 = len(tbl.scan(snapshot_id=snaps[0].snapshot_id).to_arrow())
cnt_s2 = len(tbl.scan(snapshot_id=snaps[1].snapshot_id).to_arrow())
print(f"\nTime Travel Iceberg vérifié : Snapshot 1 = {cnt_s1:,} lignes | Snapshot 2 = {cnt_s2:,} lignes")

print("\n=== 2. VÉRIFICATION CROISÉE GOLD : DUCKDB (dbt) vs PYSPARK ===")
diff = con.execute(f"""
    WITH d AS (
        SELECT commune, code_insee, fenetre, nb_releves, nb_stations,
               velos_dispo_moy, taux_remplissage_pct, pct_stations_vides
        FROM read_parquet('s3://{bucket}/processed/gold_dbt/gold_commune_fenetre.parquet')
    ),
    s AS (
        SELECT commune, code_insee, fenetre, nb_releves, nb_stations,
               velos_dispo_moy, taux_remplissage_pct, pct_stations_vides
        FROM read_parquet('s3://{bucket}/processed/gold_spark/gold_commune_fenetre/*.parquet')
    )
    SELECT
        (SELECT count(*) FROM d) AS lignes_duckdb,
        (SELECT count(*) FROM s) AS lignes_pyspark,
        (SELECT count(*) FROM (SELECT * FROM d EXCEPT SELECT * FROM s)) AS ecarts_d_minus_s,
        (SELECT count(*) FROM (SELECT * FROM s EXCEPT SELECT * FROM d)) AS ecarts_s_minus_d
""").fetchdf()
print(diff.to_string(index=False))
con.close()
