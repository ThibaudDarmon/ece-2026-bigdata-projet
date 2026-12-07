{{ config(
    location="s3://" ~ env_var('LAB_BUCKET_NAME') ~ "/processed/gold_dbt/gold_top_saturation.parquet"
) }}

SELECT
    station_id,
    nom_station,
    commune,
    fenetre,
    MAX(capacite) AS capacite,
    count(*) AS nb_releves,
    ROUND(AVG(velos_disponibles), 2) AS velos_dispo_moy,
    ROUND(AVG(bornettes_libres), 2) AS bornettes_libres_moy,
    ROUND(100.0 * AVG(CASE WHEN velos_disponibles = 0 THEN 1.0 ELSE 0.0 END), 1) AS pct_vide,
    ROUND(100.0 * AVG(CASE WHEN bornettes_libres = 0 THEN 1.0 ELSE 0.0 END), 1) AS pct_pleine
FROM {{ ref('stg_velib_snapshots') }}
WHERE est_en_fonctionnement = true
  AND NOT is_stale
  AND capacite > 0
GROUP BY station_id, nom_station, commune, fenetre
ORDER BY pct_vide DESC, pct_pleine DESC, capacite DESC
