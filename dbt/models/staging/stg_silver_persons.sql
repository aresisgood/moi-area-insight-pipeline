-- 商業 staging 顯式投影非敏感欄位，絕不使用 SELECT *，且不選取身心障礙欄位（docs/adr/0005）。
SELECT
    snapshot_id,
    data_version,
    reference_date,
    person_sn,
    household_sn,
    gender_cd,
    birthday_date,
    birth_place_cd,
    education_cd,
    marriage_cd,
    living_type_cd,
    move_cnt,
    movein_date,
    first_child_birthday,
    first_own_house_year,
    child_cnt,
    is_living_same_county,
    having_house_type_cd
FROM {{ source('silver', 'simulated_persons') }}
