SELECT *
FROM {{ ref('stg_velib_snapshots') }}
WHERE (velos_mecaniques + velos_electriques) <> velos_disponibles
