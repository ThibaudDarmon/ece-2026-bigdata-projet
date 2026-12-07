{{ config(
    location="s3://" ~ env_var('LAB_BUCKET_NAME') ~ "/processed/gold_dbt/gold_commune_fenetre.parquet"
) }}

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
FROM {{ ref('stg_velib_snapshots') }}
WHERE est_en_fonctionnement = true
  AND NOT is_stale
  AND capacite > 0
GROUP BY commune, code_insee, fenetre
ORDER BY nb_stations DESC, fenetre
