{{ config(
    location="s3://" ~ env_var('LAB_BUCKET_NAME') ~ "/processed/silver_dbt/dim_station.parquet"
) }}

WITH raw_complete AS (
    SELECT
        CAST("Identifiant station" AS BIGINT) AS station_id,
        trim("Nom station") AS nom_station,
        try_cast("Capacité de la station" AS INTEGER) AS capacite_ref,
        try_cast(split_part("Coordonnées géographiques", ',', 1) AS DOUBLE) AS latitude,
        try_cast(split_part("Coordonnées géographiques", ',', 2) AS DOUBLE) AS longitude,
        trim("Nom communes équipées") AS commune,
        trim("Code INSEE communes équipées") AS code_insee,
        try_cast("Actualisation de la donnée" AS TIMESTAMPTZ) AS actualisation_ts
    FROM read_csv(
        's3://{{ env_var("LAB_BUCKET_NAME") }}/raw/velib/*/*/*.csv',
        delim=';', header=true, all_varchar=true
    )
    WHERE "Nom station" IS NOT NULL AND trim("Nom station") <> ''
)
SELECT
    station_id,
    nom_station,
    capacite_ref,
    latitude,
    longitude,
    commune,
    code_insee
FROM raw_complete
QUALIFY row_number() OVER (
    PARTITION BY station_id
    ORDER BY actualisation_ts DESC NULLS LAST
) = 1
