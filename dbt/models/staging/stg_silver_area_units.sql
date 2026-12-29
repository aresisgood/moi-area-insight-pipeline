SELECT
    snapshot_id,
    data_version,
    reference_date,
    addr_city_cd,
    coun_cd
FROM {{ source('silver', 'area_units') }}
