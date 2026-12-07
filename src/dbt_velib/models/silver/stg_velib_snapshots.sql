{{ config(
    location="s3://" ~ env_var('LAB_BUCKET_NAME') ~ "/processed/silver_dbt/stg_velib_snapshots.parquet"
) }}

WITH raw AS (
    SELECT
        CAST("Identifiant station" AS BIGINT) AS station_id,
        NULLIF(trim("Nom station"), '') AS nom_station_raw,
        ("Station en fonctionnement" = 'OUI') AS est_en_fonctionnement,
        try_cast("Capacité de la station" AS INTEGER) AS capacite_raw,
        try_cast("Nombre bornettes libres" AS INTEGER) AS bornettes_libres,
        try_cast("Nombre total vélos disponibles" AS INTEGER) AS velos_disponibles,
        try_cast("Vélos mécaniques disponibles" AS INTEGER) AS velos_mecaniques,
        try_cast("Vélos électriques disponibles" AS INTEGER) AS velos_electriques,
        ("Borne de paiement disponible" = 'OUI') AS paiement_cb,
        ("Retour vélib possible" = 'OUI') AS retour_possible,
        try_cast("Actualisation de la donnée" AS TIMESTAMPTZ) AS actualisation_ts,
        try_cast(split_part("Coordonnées géographiques", ',', 1) AS DOUBLE) AS latitude_raw,
        try_cast(split_part("Coordonnées géographiques", ',', 2) AS DOUBLE) AS longitude_raw,
        NULLIF(trim("Nom communes équipées"), '') AS commune_raw,
        NULLIF(trim("Code INSEE communes équipées"), '') AS code_insee_raw,
        regexp_extract(filename, '(\d{4}-\d{2}-\d{2})', 1) AS date_collecte,
        regexp_extract(filename, '/(matin|soir)/', 1) AS fenetre,
        strptime(
            regexp_extract(filename, 'velib_(\d{4}-\d{2}-\d{2}T\d{2}-\d{2})\.csv', 1),
            '%Y-%m-%dT%H-%M'
        ) AS snapshot_ts,
        regexp_extract(filename, '[^/]+$') AS fichier_source
    FROM read_csv(
        's3://{{ env_var("LAB_BUCKET_NAME") }}/raw/velib/*/*/*.csv',
        delim=';', header=true, all_varchar=true, filename=true
    )
),
repaired AS (
    SELECT
        r.station_id,
        COALESCE(r.nom_station_raw, d.nom_station) AS nom_station,
        r.est_en_fonctionnement,
        COALESCE(r.capacite_raw, d.capacite_ref) AS capacite,
        r.bornettes_libres,
        r.velos_disponibles,
        r.velos_mecaniques,
        r.velos_electriques,
        r.paiement_cb,
        r.retour_possible,
        r.actualisation_ts,
        COALESCE(r.latitude_raw, d.latitude) AS latitude,
        COALESCE(r.longitude_raw, d.longitude) AS longitude,
        COALESCE(r.commune_raw, d.commune) AS commune,
        COALESCE(r.code_insee_raw, d.code_insee) AS code_insee,
        r.date_collecte,
        r.fenetre,
        r.snapshot_ts,
        r.fichier_source,
        (r.nom_station_raw IS NULL) AS meta_reparee,
        (r.actualisation_ts < TIMESTAMPTZ '2026-12-03 00:00:00+00') AS is_stale
    FROM raw r
    LEFT JOIN {{ ref('dim_station') }} d
        ON r.station_id = d.station_id
)
SELECT
    *,
    (capacite - (bornettes_libres + velos_disponibles)) AS ecart_capacite,
    ROUND(velos_disponibles::DOUBLE / NULLIF(capacite, 0), 4) AS taux_remplissage
FROM repaired
