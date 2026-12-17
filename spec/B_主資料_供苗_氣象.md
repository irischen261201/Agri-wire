# B 組：主資料＋供苗 DS02＋歷史氣象 DS07（＋最後的 PostgreSQL 載入）

先讀 `00_共用規格.md`。B 組要**最先**產出主資料，交給 A、C 組。
產出：`products`、`markets`、`product_code_maps`、`weather_stations`、`weather_station_products`、`seedling_reports`、`weather_daily`（欄位以 `schema.sql` 為準）。

## 1. 主資料（來源全部在 `spec\config\`，`source_key=MASTER`）

| 輸入 | 輸出 | 規則 |
|---|---|---|
| `products_seed.csv` | `products.csv` | product_id 不可重複 |
| `markets_seed.csv` | `markets.csv` | 照抄 |
| `product_code_map_seed.csv` | `product_code_maps.csv` | 見下方檢查；加 `map_id`（1 起流水號）；`Y/N` 轉成 `true/false` |
| `weather_stations_seed.csv` | `weather_stations.csv` | station_id 不可重複；station_type 只能 cwb/auto/agr；station_role 只能 market/production |
| `weather_station_products_seed.csv` | `weather_station_products.csv` | 測站與商品都要存在；(測站, 商品) 不可重複 |

對照表檢查（任一失敗就停止並指出第幾列）：
1. product_id 存在；code_system 只能 `MOA_MARKET`／`CCC`／`MOA_SEEDLING`；series_role 只能 `domestic_member`／`separate`／`import_line`／`excluded`／`trade_member`／`seedling`；mapping_status 只能 `approved`／`pending`／`rejected`。
2. 日期是 `YYYY-MM-DD` 或空白，`valid_from ≤ valid_to`。
3. `in_domestic_total=Y` 或 `is_benchmark=Y` 的列，series_role 必須是 `domestic_member`。
4. 每個「商品 × 代碼系統」最多一個代表規格（is_benchmark）。
5. 同一個「代碼系統 × 代碼」的有效期間不可重疊。
6. 有 pending 的代碼要在執行紀錄警告（A、C 組清洗時會隔離）。

測站缺口（已寫在種子檔 gap_note，照抄即可）：臺中和平（甘藍第 3 名）沒有合適測站；蔥第 1 名芳苑由埔鹽代表。蘋果、櫻桃不配測站。

## 2. DS02 供苗：來源與參數

- 端點：`GET https://data.moa.gov.tw/Service/OpenData/TransService.aspx?UnitId=<UnitId>&IsTransData=1`
- **不可帶 api_key**（帶了會回空陣列）。不需要金鑰。
- UnitId 取自對照表 `code_system=MOA_SEEDLING`：甘藍 `KAKZOiDQJfKu`、結球白菜 `DuWpLuFvskjJ`、花椰菜（白花椰菜）`i3P7o2A3u40H`。MVP 不做青花菜。
- 每次回傳全部歷史（JSON 陣列），2024 年以前的在 Transform 才濾掉。共 3 次請求。
- 每筆欄位：`year`（民國年）、`month`、`season`（上旬／中旬／下旬）、`harvesting`（例如 `2上旬`）、`estimate_value`（出苗量，**單位千株**）、`warning_light`（green／yellow／red／purple）、`ave_value_yoy_in_3yrs`（近 3 年平均，千株）、`persent_yoy_in_3yrs`（官方增減百分比，例如 `+10%`，偶爾只寫 `0`）。

## 3. DS02 Transform 規則

1. 旬別轉日期：上旬 1–10 日、中旬 11–20 日、下旬 21 日–月底 → `period_start`、`period_end`。月份或旬別不合法 → 隔離 `DQ-01`。
2. `period_start` 早於 2024-01-01 或晚於 2026-11-30 → 略過（不算隔離）。
3. 預定採收 `harvesting`：`(\d{1,2})(上旬|中旬|下旬)`；採收月份比公告月份小就是**隔年**（113 年 12 月公告、採收 2 上旬 → 2025-02-01～02-10）。格式錯 → 隔離 `DQ-01 invalid_harvesting`。
4. 單位：`seedling_count`＝千株×1000（株，整數）；`seedling_count_k_raw` 存原值。
5. 近 3 年平均＝0 表示沒有比較基準：`avg_3yr_count`、`comparison_pct`、`comparison_pct_calc` 都存空值（不當成 0）。
6. 有基準時：`comparison_pct`＝官方百分比的數字（`+10%`→10）；`comparison_pct_calc`＝(出苗−平均)/平均×100，四捨五入到小數 2 位。兩者差超過 1 個百分點 → `dq_flag`＝`DQ-07 percent_mismatch`，**整列保留、不改官方值**。（決定：儀表板顯示官方值，但 dq_flag 有值時標示「官方資訊有誤」。12/15 實測有 7 筆。）
7. warning_light 不在四色內 → 隔離 `DQ-15 unknown_warning_light`；數值不是數字 → 隔離 `DQ-15 non_numeric_value`；官方百分比格式不認得 → 隔離 `DQ-15 invalid_percent`；負數 → 隔離 `DQ-05 negative_value`。
8. 主鍵 `product_id + roc_year + report_month + season + revision_no`（revision_no＝1），重複依共用規格處理。
9. 供苗是「出苗量」不是產量。
10. 隔離檔：`etl\data\quarantine\seedling_reports_quarantine.csv`（欄位照共用規格第 7 節，`record_pk`＝`product_id|year|month|season`）。沒有隔離資料也要交空檔；dq_flag 的 7 筆是「標記」不是隔離，留在 silver。

## 4. DS07 歷史氣象（CODiS 人工下載檔）

### 4.1 下載（Iris 負責，12/17 完成；2026-12-16 決定）

1. 打開 https://codis.cwa.gov.tw/StationData 。
2. 在測站清單搜尋測站代碼，點開資料報表。7 站：`466920 臺北`、`C0U720 南山`、`C0I480 梅峰`、`C0K390 土庫`、`C0G720 溪州`、`C0G800 埔鹽`、`A2K570 古坑(花卉中心)`。
3. 報表選「**全項逐日月報表**」（單項逐日年報表沒有風速，不能用），選年月，下載 CSV。
4. 每站 2024-01 到 2026-11 共 35 個月，7 站共 245 個檔。
5. 檔名保持 CODiS 預設 `<測站代碼>-YYYY-MM.csv`（例 `C0U720-2024-01.csv`），**不要改名、不要用 Excel 開啟另存**。
6. 放進 `etl\data\inbox\codis\`。
7. **不要**寫程式打 CODiS 網頁背後的內部端點批次下載（SRS 禁止）。

### 4.2 檔案格式

- UTF-8 with BOM，每格都有雙引號。
- 前面有標題列：一列中文欄名（例如 `"觀測時間(day)","氣溫(℃)","最高氣溫(℃)",...`），可能還有一列英文欄名（`ObsTime`、`Temperature`、`T Max`...）。
- 資料列：第一格是日期 `01`～`31`。
- CODiS 會拿掉全空的欄，所以**每站欄位不同**，一定要用欄名找欄，不可用位置。

### 4.3 Transform 規則

1. 登記：inbox 的檔登記進 Bronze（`source_key=DS07`、`data_mode=manual_verified`）。
2. 由檔名決定測站與年月；檔名不符 → 警告並略過；測站不在 weather_stations → 警告並略過。
3. 同一測站同一月份登記過好幾次時，只用 `retrieved_at` 最新的檔。
4. 要取的欄位：
   | 輸出欄 | 中文欄名 | 英文欄名 | 合理範圍 |
   |---|---|---|---|
   | temp_mean_c | 氣溫(℃) | Temperature | −30～45 |
   | temp_max_c | 最高氣溫(℃) | T Max | −30～45 |
   | temp_min_c | 最低氣溫(℃) | T Min | −30～45 |
   | wind_speed_ms | 風速(m/s) | WS | 0～75 |
   | gust_ms | 最大瞬間風(m/s) | WSGust | 0～100 |
   | precip_mm | 降水量(mm) | Precp | 0～1500 |
5. 特殊符號不補零：數值欄空值，符號存在同名 `_code` 欄。`T`＝微量雨（<0.5 mm）、`x`＝儀器故障、`&`＝併入下一筆累積、`V`＝風向不定、`/`＝不明、`--` 或空白＝無觀測（空白也寫 `--`）、檔案沒有該欄＝`NO_COLUMN`。**數值與 _code 恰好一個有值。**
6. 不是數字 → 隔離 `DQ-15 <欄名>_not_number`；超出範圍 → 隔離 `DQ-04 <欄名>_out_of_range`；最低溫 > 最高溫 → 隔離 `DQ-07 temp_min_gt_max`；日期不存在（例如 2 月 30 日）→ 隔離 `DQ-01 invalid_day`。同一天有多個原因時用 `; ` 串在同一列。隔離檔 `etl\data\quarantine\weather_daily_quarantine.csv`（欄位照共用規格第 7 節，`record_pk`＝`測站代碼|日期`，`raw_json` 放檔名與該列原始儲存格）。
7. 只留 2024-01-01～2026-11-30；主鍵 `station_id + obs_date`。
8. 執行結束列出每站「有幾個月／缺哪幾個月」，請下載的人補。

## 5. 驗收標準

- `python spec\validate\validate_outputs.py --data etl\data --group B` 沒有 ERROR。
- 主資料先交（12/17）時供苗、氣象還沒做，改用 `python spec\validate\validate_outputs.py --data etl\data --tables products markets product_code_maps weather_stations weather_station_products`，要 ERROR 0（主資料沒有 source_documents，只驗這 5 張表時腳本不會要求）。
- product_code_maps 的列數＝種子檔列數；7 個測站、10 筆測站商品對照。
- seedling_reports：3 個商品，到 2026-11-30 共 180 列（12/15 實測，最後一旬是 2026-11 下旬），其中 dq_flag 有值的 7 列（官方只在有育苗的旬發布，不是每旬都有）。
- weather_daily：每站從 2024-01-01 到 2026-11-30 每天一列（1,065 天）。
- 抽 2 個旬回農業部供苗網頁核對；抽 2 天回 CODiS 網頁核對雨量與氣溫。

## 6. PostgreSQL 載入（可選，三組資料合併後）

見 `00_共用規格.md` 第 10 節。三組的 PR 都合併進 main 後，repo 的 `etl\data\` 就是合併好的資料（三組檔名不同，不會互蓋），直接從這裡載入。

## 7. 給 AI agent 的提示詞（整段貼上）

```
你要幫我寫 Agri-Wire MVP 的 B 組 ETL（主資料、供苗 DS02、歷史氣象 DS07，最後可選載入 PostgreSQL），語言 Python 3.12。
請先完整閱讀 agri-wire repo 的 spec\ 資料夾（規格包）：README.md、00_共用規格.md、B_主資料_供苗_氣象.md、schema.sql、交付清單.md、config\ 與 templates\ 底下的檔案。
規則：
1. 規格是唯一依據。規格沒寫到、或兩處說法不一致時，先停下來問我，不要自己猜，也不要擅自擴大範圍。
2. 程式放在 etl\group_b\，並在該資料夾的 README.md 寫清楚執行順序、需要的人工檔、用到的環境變數名稱；輸出放在 etl\data\ 底下，結構、檔名、欄位、型態、CSV 格式完全照 00_共用規格.md 與 schema.sql；隔離檔照 00_共用規格.md 第 7 節（8 欄，沒有隔離資料也要輸出空檔）；交付內容照 交付清單.md。
3. config\ 的種子檔是已核准的決定，只能讀，不可修改（spec\ 底下任何檔案都不可修改）；檢查不過就停下來告訴我哪一列有問題。
4. 供苗 API 不可帶 api_key。CODiS 只處理我人工下載放進 inbox 的檔，不可寫程式去打 CODiS 網頁背後的端點。
5. 原始資料先存 Bronze 再解析；Bronze 不可覆寫；每支程式都寫 etl_runs，可以重跑。
6. 先做主資料並給我看各表筆數；再做供苗，給我看筆數、dq_flag 筆數與隔離原因統計；氣象等我給你檔案再做。
7. 最後執行 python spec\validate\validate_outputs.py --data etl\data --group B，把結果貼給我；有 ERROR 就修到沒有為止，WARN 要逐條說明原因。
請先列出你的實作計畫和你看不懂或覺得有疑問的地方，等我確認再開始寫程式。
```
