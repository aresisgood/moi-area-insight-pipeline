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
    {{ is_valid_code('household_type_cd', var('valid_household_type_codes')) }}
        AS is_valid_household_type,
    {{ is_valid_code('purpose_group_cd', var('valid_purpose_group_codes')) }}
        AS is_valid_purpose_group,
    {{ is_valid_code('materials_group_cd', var('valid_materials_group_codes')) }}
        AS is_valid_materials_group,
    {{ is_valid_code('is_in_active_fault', var('valid_hazard_flag_codes')) }}
        AS is_valid_active_fault,
    {{ is_valid_code('is_in_lique_faction', var('valid_liquefaction_codes')) }}
        AS is_valid_liquefaction,
    {{ is_valid_code('is_in_dip_slope', var('valid_hazard_flag_codes')) }}
        AS is_valid_dip_slope
FROM {{ source('silver', 'simulated_households') }}
