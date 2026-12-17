# C 組（Peggy）：GA30 貿易、DS05 歷史颱風、DS06 颱風警報快照

本資料夾存放 C 組 ETL 程式（依 2026-12-17 修訂規格，不產生 `meta/` 與隔離檔，原始檔存於 `etl\data\bronze\<來源>\<YYYYmmddTHHMMSS>\`）。

## 1. 需要的人工檔（先放進 `etl\data\inbox\`，不進 Git）

1. **GA30 貿易**：`etl\data\inbox\ga30\`
   - 從關務署 GA30 下載 3 個 Big5（`cp950`）CSV：`GA30_import_113.csv`、`GA30_import_114.csv`、`GA30_import_115.csv`。
   - 進出口別必須只勾 **「進口總值(含復進口)」**，涵蓋 8 個核准 CCC 號列、113/1～115/11、全部國家（不勾合計）。
   - **不可用 Excel 開啟另存**（會破壞編碼並造成號列前導 `0` 遺失）。
2. **DS05 歷史颱風**：`etl\data\inbox\ds05\`
   - 依 `spec\config\typhoon_events_manual_template.csv` 抄錄 2024-01-01～2026-11-30 共 14 個颱風，存為 UTF-8 CSV（如 `typhoon_events_20261217.csv`）。
   - 經另一位成員複核核准後，將 `review_status` 改為 `APPROVED`、填寫 `reviewed_by` 與 `reviewed_at` 並另存新檔放進 `inbox\ds05\` 再重跑即可覆蓋更新。

## 2. 用到的環境變數

放於 `etl\.env`（不進 Git）：
- `CWA_API_KEY`：中央氣象署開放資料平臺授權碼（DS06 使用，放於 HTTP Header `Authorization`，不寫進網址或檔案）。

## 3. 執行順序（在 repo 根目錄執行）

```powershell
# 1. GA30 貿易（inbox -> bronze\GA30 -> silver\monthly_imports.csv, silver\countries.csv）
python etl\group_c\etl_ga30.py

# 2. DS05 歷史颱風（inbox -> bronze\DS05 -> silver\typhoon_events.csv）
python etl\group_c\etl_ds05.py

# 3. DS06 颱風警報快照（API -> bronze\DS06 -> silver\typhoon_warning_snapshots.csv）
python etl\group_c\extract_ds06.py
python etl\group_c\transform_ds06.py

# 4. 驗收（ERROR 必須為 0）
python spec\validate\validate_outputs.py --data etl\data --group C
```

## 4. 已知限制與排除統計

- **DS05 歷史颱風**：
  - 2024–2026 共 14 筆（2024: 4、2025: 5、2026: 5），排除 0 筆。
  - 其中 4 筆為只發海上警報（`SEA_ONLY`：薇帕、紅霞、白海豚、沙德爾），保留於表內並標註 `in_event_analysis=false`。
  - 目前 14 筆皆為 `PENDING_REVIEW`（尚未完成雙人複核核准），驗收腳本會顯示 1 筆 WARN，待複核填寫 `APPROVED` 後即消除。
- **DS06 颱風警報快照**：
  - 12 月抓取當下僅回傳第 29 號颱風（薔琵）之最後一則「解除颱風警報」公報（1 筆），屬正常現象。
- **GA30 貿易**：
  - 2024-01～2026-11 共 876 筆進口資料、23 個國家，丟棄合計列（DQ-11）0 筆、排除 0 筆。
  - 115 年 11 月原檔日期為 `115年11月(初步值)`，`roc_month` 保留原值並解析為 `2026-11-01`。
  - 8 個 CCC 號列月份覆蓋（滿月 35 個月）：`07039000001`、`07041000007`、`07049010008`、`07049090902`、`08081000002`、`08092900000` 皆為 35/35 個月；`08051020001`（鮮橙 3/1–9/30 進口）為 24/35 個月、`08051091005`（其他鮮橙）為 25/35 個月，皆屬正常季節性進口。
