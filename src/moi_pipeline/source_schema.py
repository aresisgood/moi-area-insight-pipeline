"""官方來源 CSV「人+建物+地理資訊模擬資料」欄位定義。

欄位名稱、型態與代碼表抄錄自官方成果報告
（113年內政大數據連結應用委外服務案模擬資料修正版產製成果報告 V1.0，表11）。

`disability_lv` 為 CSV 實際欄名；報告文件使用 `new_disability_category`，
兩者為已知的文件與實檔欄名差異，管線只採用 `disability_lv`
（詳見 docs/adr/0006-canonical-column-name-disability-lv.md）。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

SourceDType = Literal["int", "str", "date", "numeric"]


@dataclass(frozen=True)
class SourceColumn:
    name: str
    dtype: SourceDType


@dataclass(frozen=True)
class SourceDocDiscrepancy:
    """官方文件與實檔之間的已知差異及可稽核決策。"""

    doc_column: str
    csv_column: str
    resolution: str
    rationale: str
    reference: str


KNOWN_SOURCE_DOC_DISCREPANCIES: tuple[SourceDocDiscrepancy, ...] = (
    SourceDocDiscrepancy(
        doc_column="new_disability_category",
        csv_column="disability_lv",
        resolution="adopt_csv_column_only",
        rationale=(
            "官方 CSV 實際標頭為 disability_lv，成果報告 V1.0 表 11 記為 "
            "new_disability_category；管線僅採用 disability_lv，不維持兩套欄名。"
        ),
        reference="docs/adr/0006-canonical-column-name-disability-lv.md",
    ),
)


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

# 欄位粒度歸屬（依官方成果報告 V1.0 第三節步驟 1 與 docs/adr/0005）：
# - 識別鍵（2 欄）：person_sn（模擬人口主鍵）、household_sn（模擬家戶主鍵／外鍵）
# - 模擬人口屬性（14 欄）：僅歸屬模擬人口
# - 模擬家戶屬性（5 欄）＋ 戶籍所在建物屬性（8 欄）＝ 13 欄：僅歸屬模擬家戶
PERSON_ATTRIBUTE_COLUMNS: tuple[str, ...] = (
    "gender_cd",
    "birthday_date",
    "birth_place_cd",
    "education_cd",
    "marriage_cd",
    "living_type_cd",
    "disability_lv",
    "move_cnt",
    "movein_date",
    "first_child_birthday",
    "first_own_house_year",
    "child_cnt",
    "is_living_same_county",
    "having_house_type_cd",
)

HOUSEHOLD_ADDRESS_COLUMNS: tuple[str, ...] = (
    "coun_cd",
    "addr_city_cd",
    "addr_village_cd",
)

HOUSEHOLD_PROFILE_COLUMNS: tuple[str, ...] = (
    "household_type_cd",
    "low_type_cd",
)

HOUSEHOLD_ADDRESS_AND_PROFILE_COLUMNS: tuple[str, ...] = (
    *HOUSEHOLD_ADDRESS_COLUMNS,
    *HOUSEHOLD_PROFILE_COLUMNS,
)

HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS: tuple[str, ...] = (
    "floor_group_cd",
    "purpose_group_cd",
    "materials_group_cd",
    "b_area",
    "b_age",
    "is_in_active_fault",
    "is_in_lique_faction",
    "is_in_dip_slope",
)

HOUSEHOLD_LEVEL_COLUMNS: tuple[str, ...] = (
    *HOUSEHOLD_ADDRESS_AND_PROFILE_COLUMNS,
    *HOUSEHOLD_BUILDING_ATTRIBUTE_COLUMNS,
)

# 官方代碼表中的「未知／NULL」保留代碼（抄錄自官方成果報告附錄）。
UNKNOWN_AREA_CODE = "99"
UNKNOWN_BIRTH_PLACE_CODE = "99"
UNKNOWN_EDUCATION_CODE = "6"
UNKNOWN_HAVING_HOUSE_TYPE_CODE = "99"
UNKNOWN_FLOOR_GROUP_CODE = "99"
UNKNOWN_HAZARD_FLAG_CODE = "2"  # is_in_active_fault / is_in_dip_slope
UNKNOWN_LIQUE_FACTION_CODE = "4"  # is_in_lique_faction

# 敏感身分屬性（原住民身分、身心障礙、低收入身分）：
# 依 docs/adr/0005 不得進入商業 mart 的 schema 與 dbt lineage。
SENSITIVE_IDENTITY_COLUMNS: tuple[str, ...] = (
    "disability_lv",
    "low_type_cd",
)
SENSITIVE_IDENTITY_DOC_ALIASES: tuple[str, ...] = tuple(
    d.doc_column for d in KNOWN_SOURCE_DOC_DISCREPANCIES
)
SENSITIVE_IDENTITY_NAME_PATTERNS: tuple[str, ...] = (
    "disability",
    "low_type",
    "low_income",
    "indigenous",
    "aboriginal",
)

assert set(PERSON_ATTRIBUTE_COLUMNS).isdisjoint(HOUSEHOLD_LEVEL_COLUMNS)
assert (
    {"person_sn", "household_sn"} | set(PERSON_ATTRIBUTE_COLUMNS) | set(HOUSEHOLD_LEVEL_COLUMNS)
) == set(SOURCE_COLUMN_NAMES), "29 欄必須完整且互斥地分配至鍵值、模擬人口或模擬家戶"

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
