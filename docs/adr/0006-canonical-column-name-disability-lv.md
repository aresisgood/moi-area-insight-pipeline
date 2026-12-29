# 以 `disability_lv` 作為身心障礙欄位唯一正式名稱

官方成果報告（V1.0 表 11）將身心障礙欄位記為 `new_disability_category`，但官方實際釋出的 CSV 標題為 `disability_lv`。管線以 CSV 實際欄名 `disability_lv` 作為唯一正式欄名，不同時維護兩套欄名或自動別名轉換；此文件與實檔差異以結構化決策紀錄保存於來源契約與每筆 Bronze 快照 metadata 供稽核，若未來來源改用 `new_disability_category` 將由契約驗證直接擋下並明確提示此決策，避免靜默 schema drift。
