import os
import time
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
endpoint = os.environ.get("AWS_S3_ENDPOINT", "https://s3.seaweedfs.adm.adaltas.cloud")
if not endpoint.startswith("http"):
    endpoint = f"https://{endpoint}"

raw_path = f"s3a://{bucket}/raw/velib"
silver_out = f"s3a://{bucket}/processed/silver_spark/stg_velib_snapshots"
gold_out = f"s3a://{bucket}/processed/gold_spark/gold_commune_fenetre"

t0 = time.perf_counter()

spark = (
    SparkSession.builder
    .appName("velib-pyspark-etl")
    .master("local[2]")
    .config("spark.driver.memory", "1536m")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print(f"=== Lecture Bronze S3 (PySpark 4.3) : {raw_path} ===")
df_raw = (
    spark.read
    .option("header", "true")
    .option("sep", ";")
    .option("recursiveFileLookup", "true")
    .csv(raw_path)
    .withColumn("source_path", F.input_file_name())
)

# 1. Référentiel dim_station depuis les 14 snapshots complets
w_latest = Window.partitionBy("station_id").orderBy(F.col("actualisation_ts").desc_nulls_last())
df_dim = (
    df_raw
    .filter(F.col("Nom station").isNotNull() & (F.trim(F.col("Nom station")) != ""))
    .select(
        F.col("Identifiant station").cast("bigint").alias("station_id"),
        F.trim(F.col("Nom station")).alias("nom_station"),
        F.col("Capacité de la station").cast("int").alias("capacite_ref"),
        F.split(F.col("Coordonnées géographiques"), ",").getItem(0).cast("double").alias("latitude"),
        F.split(F.col("Coordonnées géographiques"), ",").getItem(1).cast("double").alias("longitude"),
        F.trim(F.col("Nom communes équipées")).alias("commune"),
        F.trim(F.col("Code INSEE communes équipées")).alias("code_insee"),
        F.to_timestamp(F.col("Actualisation de la donnée")).alias("actualisation_ts"),
    )
    .withColumn("rn", F.row_number().over(w_latest))
    .filter(F.col("rn") == 1)
    .drop("rn", "actualisation_ts")
)

# 2. Couche Silver nettoyée + réparation des 6 100 lignes sans métadonnées
df_typed = df_raw.select(
    F.col("Identifiant station").cast("bigint").alias("station_id"),
    F.when(F.trim(F.col("Nom station")) == "", None).otherwise(F.trim(F.col("Nom station"))).alias("nom_station_raw"),
    (F.col("Station en fonctionnement") == "OUI").alias("est_en_fonctionnement"),
    F.col("Capacité de la station").cast("int").alias("capacite_raw"),
    F.col("Nombre bornettes libres").cast("int").alias("bornettes_libres"),
    F.col("Nombre total vélos disponibles").cast("int").alias("velos_disponibles"),
    F.col("Vélos mécaniques disponibles").cast("int").alias("velos_mecaniques"),
    F.col("Vélos électriques disponibles").cast("int").alias("velos_electriques"),
    (F.col("Borne de paiement disponible") == "OUI").alias("paiement_cb"),
    (F.col("Retour vélib possible") == "OUI").alias("retour_possible"),
    F.to_timestamp(F.col("Actualisation de la donnée")).alias("actualisation_ts"),
    F.split(F.col("Coordonnées géographiques"), ",").getItem(0).cast("double").alias("latitude_raw"),
    F.split(F.col("Coordonnées géographiques"), ",").getItem(1).cast("double").alias("longitude_raw"),
    F.when(F.trim(F.col("Nom communes équipées")) == "", None).otherwise(F.trim(F.col("Nom communes équipées"))).alias("commune_raw"),
    F.when(F.trim(F.col("Code INSEE communes équipées")) == "", None).otherwise(F.trim(F.col("Code INSEE communes équipées"))).alias("code_insee_raw"),
    F.regexp_extract(F.col("source_path"), r"(\d{4}-\d{2}-\d{2})", 1).alias("date_collecte"),
    F.regexp_extract(F.col("source_path"), r"/(matin|soir)/", 1).alias("fenetre"),
    F.regexp_extract(F.col("source_path"), r"[^/]+$", 0).alias("fichier_source"),
)

df_silver = (
    df_typed.alias("r")
    .join(df_dim.alias("d"), on="station_id", how="left")
    .select(
        F.col("station_id"),
        F.coalesce(F.col("r.nom_station_raw"), F.col("d.nom_station")).alias("nom_station"),
        F.col("r.est_en_fonctionnement"),
        F.coalesce(F.col("r.capacite_raw"), F.col("d.capacite_ref")).alias("capacite"),
        F.col("r.bornettes_libres"),
        F.col("r.velos_disponibles"),
        F.col("r.velos_mecaniques"),
        F.col("r.velos_electriques"),
        F.col("r.paiement_cb"),
        F.col("r.retour_possible"),
        F.col("r.actualisation_ts"),
        F.coalesce(F.col("r.latitude_raw"), F.col("d.latitude")).alias("latitude"),
        F.coalesce(F.col("r.longitude_raw"), F.col("d.longitude")).alias("longitude"),
        F.coalesce(F.col("r.commune_raw"), F.col("d.commune")).alias("commune"),
        F.coalesce(F.col("r.code_insee_raw"), F.col("d.code_insee")).alias("code_insee"),
        F.col("r.date_collecte"),
        F.col("r.fenetre"),
        F.col("r.fichier_source"),
        F.col("r.nom_station_raw").isNull().alias("meta_reparee"),
        (F.col("r.actualisation_ts") < F.lit("2026-12-03 00:00:00").cast("timestamp")).alias("is_stale"),
    )
    .withColumn("ecart_capacite", F.col("capacite") - (F.col("bornettes_libres") + F.col("velos_disponibles")))
)

df_silver.cache()
total_rows = df_silver.count()
repaired_rows = df_silver.filter(F.col("meta_reparee")).count()
null_communes = df_silver.filter(F.col("commune").isNull()).count()
print(f"Silver PySpark : {total_rows:,} lignes | Réparées : {repaired_rows:,} | Communes nulles restantes : {null_communes}")

df_silver.write.mode("overwrite").partitionBy("date_collecte", "fenetre").parquet(silver_out)

# 3. Couche Gold (commune x fenêtre)
df_silver.createOrReplaceTempView("stg_velib")
df_gold = spark.sql("""
    SELECT
        commune,
        code_insee,
        fenetre,
        count(*) AS nb_releves,
        count(DISTINCT station_id) AS nb_stations,
        ROUND(AVG(capacite), 2) AS capacite_moy,
        ROUND(AVG(velos_disponibles), 2) AS velos_dispo_moy,
        ROUND(AVG(velos_mecaniques), 2) AS velos_meca_moy,
        ROUND(AVG(velos_electriques), 2) AS velos_elec_moy,
        ROUND(AVG(bornettes_libres), 2) AS bornettes_libres_moy,
        ROUND(100.0 * SUM(velos_disponibles) / NULLIF(SUM(capacite), 0), 2) AS taux_remplissage_pct,
        ROUND(100.0 * AVG(CASE WHEN velos_disponibles = 0 THEN 1.0 ELSE 0.0 END), 2) AS pct_stations_vides,
        ROUND(100.0 * AVG(CASE WHEN bornettes_libres = 0 THEN 1.0 ELSE 0.0 END), 2) AS pct_stations_pleines
    FROM stg_velib
    WHERE est_en_fonctionnement = true
      AND NOT is_stale
      AND capacite > 0
    GROUP BY commune, code_insee, fenetre
    ORDER BY nb_stations DESC, commune, fenetre
""")

df_gold.coalesce(1).write.mode("overwrite").parquet(gold_out)

print("\n=== TOP 10 GOLD PYSPARK (commune x fenêtre) ===")
df_gold.select("commune", "fenetre", "nb_stations", "velos_dispo_moy", "taux_remplissage_pct", "pct_stations_vides").show(10, truncate=False)

print(f"Pipeline PySpark terminé en {time.perf_counter() - t0:.2f} s.")
spark.stop()
