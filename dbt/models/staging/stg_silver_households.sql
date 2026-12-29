-- 商業 staging 顯式投影非敏感欄位，絕不使用 SELECT *，且不選取低收入身分欄位（docs/adr/0005）。
SELECT
    snapshot_id,
    data_version,
    reference_date,
    household_sn,
    coun_cd,
    addr_city_cd,
    addr_village_cd,
    household_type_cd,
    floor_group_cd,
    purpose_group_cd,
    materials_group_cd,
    b_area,
    b_age,
    is_in_active_fault,
    is_in_lique_faction,
    is_in_dip_slope,
    (
        coun_cd IS NOT NULL
        AND coun_cd <> '{{ var("unknown_area_code") }}'
        AND addr_city_cd IS NOT NULL
        AND addr_city_cd <> '{{ var("unknown_area_code") }}'
    ) AS is_valid_area_unit,
    (
        household_type_cd IS NOT NULL
        AND household_type_cd IN (
            {% for code in var('valid_household_type_codes') %}
            '{{ code }}'{% if not loop.last %}, {% endif %}
            {% endfor %}
        )
    ) AS is_valid_household_type
FROM {{ source('silver', 'simulated_households') }}
