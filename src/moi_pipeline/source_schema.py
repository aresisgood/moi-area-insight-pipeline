"""官方來源 CSV「人+建物+地理資訊模擬資料」欄位定義。

欄位名稱、型態與代碼表抄錄自官方成果報告
（113年內政大數據連結應用委外服務案模擬資料修正版產製成果報告 V1.0，表11）。

`disability_lv` 為 CSV 實際欄名；報告文件使用 `new_disability_category`，
兩者為已知的文件與實檔欄名差異，管線只採用 `disability_lv`
（詳見 docs/spec.md「Implementation Decisions」）。

本模組僅描述欄位名稱與型態，供 fixture 產生器沿用；不做解析或驗證，
資料契約與驗證邏輯屬於後續票（來源契約與 Bronze 登錄）。
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SourceColumn:
    name: str
    dtype: str  # "int" | "str" | "date" | "numeric"


# 欄位順序即官方 CSV 實際欄序。
SOURCE_COLUMNS: tuple[SourceColumn, ...] = (
    SourceColumn("person_sn", "int"),
    SourceColumn("household_sn", "int"),
    SourceColumn("coun_cd", "str"),
    SourceColumn("addr_city_cd", "str"),
    SourceColumn("addr_village_cd", "str"),
    SourceColumn("gender_cd", "str"),
    SourceColumn("birthday_date", "date"),
    SourceColumn("birth_place_cd", "str"),
    SourceColumn("education_cd", "str"),
    SourceColumn("marriage_cd", "str"),
    SourceColumn("living_type_cd", "str"),
    SourceColumn("household_type_cd", "str"),
    SourceColumn("disability_lv", "str"),
    SourceColumn("low_type_cd", "str"),
    SourceColumn("move_cnt", "int"),
    SourceColumn("movein_date", "date"),
    SourceColumn("first_child_birthday", "date"),
    SourceColumn("first_own_house_year", "int"),
    SourceColumn("child_cnt", "int"),
    SourceColumn("is_living_same_county", "str"),
    SourceColumn("having_house_type_cd", "str"),
    SourceColumn("floor_group_cd", "str"),
    SourceColumn("purpose_group_cd", "str"),
    SourceColumn("materials_group_cd", "str"),
    SourceColumn("b_area", "numeric"),
    SourceColumn("b_age", "int"),
    SourceColumn("is_in_active_fault", "str"),
    SourceColumn("is_in_lique_faction", "str"),
    SourceColumn("is_in_dip_slope", "str"),
)

SOURCE_COLUMN_NAMES: tuple[str, ...] = tuple(c.name for c in SOURCE_COLUMNS)

assert len(SOURCE_COLUMNS) == 29, "官方來源固定為 29 欄"

# 官方檔名慣例：MOI_PEOPLE_HOUSE_DTL_SIMULATION[_<資料版本>].csv
SOURCE_FILENAME_PREFIX = "MOI_PEOPLE_HOUSE_DTL_SIMULATION"

# 代碼表（節錄自附錄，僅取供 fixture 使用的代表性子集，非完整清單）。
GENDER_CODES = ("1", "2")
EDUCATION_CODES = ("1", "2", "3", "4", "5", "6")
MARRIAGE_CODES = ("1", "2", "3", "4", "5")
LIVING_TYPE_CODES = ("0", "1")
HOUSEHOLD_TYPE_CODES = ("1", "2", "3", "4", "5", "6", "7")
DISABILITY_CODES = ("0", "1")
LOW_TYPE_CODES = ("L", "M", "N")
IS_LIVING_SAME_COUNTY_CODES = ("0", "1")
HAVING_HOUSE_TYPE_CODES = ("A", "B", "C1", "C2", "D1", "D2", "E", "F", "99")
FLOOR_GROUP_CODES = ("0", "1", "2", "3", "4", "5", "99")
PURPOSE_GROUP_CODES = ("A", "F", "G", "L", "Q")
MATERIALS_GROUP_CODES = ("A", "B", "C", "D")
HAZARD_FLAG_CODES = ("0", "1", "2")  # is_in_active_fault / is_in_dip_slope 共用
LIQUE_FACTION_CODES = ("0", "1", "2", "3", "4")

# (縣市代碼, 鄉鎮市區代碼) 代表性子集，抄錄自附錄表24、表25。
COUNTY_TOWNSHIP_SAMPLES: tuple[tuple[str, str], ...] = (
    ("63000", "63000010"),  # 臺北市松山區
    ("65000", "65000010"),  # 新北市板橋區
    ("66000", "66000010"),  # 臺中市中區
    ("64000", "64000010"),  # 高雄市鹽埕區
    ("10017", "10017010"),  # 基隆市中正區
    ("09020", "09020010"),  # 金門縣金城鎮
    ("99", "99"),  # NULL
)

# 出生地代碼子集，抄錄自附錄表26。
BIRTH_PLACE_SAMPLES = ("63000", "65000", "CH", "FN", "HK_MC", "99")
