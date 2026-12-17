# B 組（Iris）：主資料、DS02 供苗、DS07 歷史氣象

## 1. 執行順序（在 repo 根目錄執行）

| 步驟 | 指令 | 產出 |
|---|---|---|
| 1. 主資料 | `python etl\group_b\build_master.py` | `etl\data\silver\` 的 products、markets、product_code_maps、weather_stations、weather_station_products；`etl\data\meta\etl_runs_MASTER.csv` |
| 2. 驗收主資料 | `python spec\validate\validate_outputs.py --data etl\data --tables products markets product_code_maps weather_stations weather_station_products` | ERROR 要是 0 |

供苗（DS02）與氣象（DS07）的程式 12/19 再補上。

## 2. 需要的人工檔

主資料不需要（只讀 `spec\config\` 的種子檔）。

## 3. 用到的環境變數

主資料不需要任何金鑰。

## 4. 已知限制

- 主資料來自已核准的種子檔，任何檢查失敗就整批停下並指出第幾列，不產生隔離檔，也沒有 source_documents。
- 預期筆數：products 7、markets 2、product_code_maps 68、weather_stations 7、weather_station_products 10。
- 每次執行會在 `etl_runs_MASTER.csv` 往後加一列。
