# A 組：行情 DS01＋休市日 DS09

先讀 `00_共用規格.md`。產出兩張表：`market_prices`、`market_closures`（欄位以 `schema.sql` 為準）。
**開始時間**：等 B 組主資料合併進 main、負責人在群組通知後才開始（預計 12/17）。開始前先 `git checkout main`、`git pull`，再開自己的分支。
清洗時讀 B 組合併進來的 `etl\data\silver\products.csv`、`markets.csv`、`product_code_maps.csv`，或直接讀 `spec\config\` 的種子檔（內容相同）。

## 1. DS01 行情：來源與參數

- 端點：`GET https://data.moa.gov.tw/api/v1/AgriProductsTransType/`
- 參數：
  | 參數 | 值 |
  |---|---|
  | `Start_time`、`End_time` | 民國日期 `113.01.01` 格式，兩個都要給 |
  | `MarketCode` | `109`（臺北一）、`104`（臺北二），一次一個 |
  | `CropCode` | 一次一個代碼 |
  | `Page` | 第 2 頁起才帶，從 2 開始 |
  | `api_key` | `etl\.env` 的 `MOA_API_KEY`；**沒帶只能拿到第一頁** |
- 回應 JSON：`{"RS": "OK", "Next": true/false, "Data": [ ... ]}`。每頁最多 1000 筆，**要翻到 `Next=false` 才算完整**。資料由新到舊，頁可能切在同一天中間。
- `Data` 每筆欄位：`TransDate`（民國 `113.01.05`）、`TcType`、`CropCode`、`CropName`、`MarketCode`、`MarketName`、`Upper_Price`、`Middle_Price`、`Lower_Price`、`Avg_Price`、`Trans_Quantity`（公斤）。
- 範圍：代碼＝`spec\config\product_code_map_seed.csv` 裡 `code_system=MOA_MARKET` 且 `series_role` 不是 `excluded` 的代碼（目前 45 個）；期間 2024-01-01 到 2026-11-30（固定截止，2026-12-16 決定）。
- 切段：代碼 × 市場 × 民國年，每段翻頁。三段固定為 `113.01.01～113.12.31`、`114.01.01～114.12.31`、`115.01.01～115.11.30`（**115 年只抓到 11/30**，2026-12-16 決定；抓超過的話 12 月資料會全部進隔離檔）。總共約 270 次請求，每次間隔 0.5 秒。
- 錯誤處理：逾時、429、5xx 退避重試（最多 4 次）；403 代表被擋（非臺灣網路或金鑰失效），立刻停止，執行紀錄記 `BLOCKED`。
- 每一頁回應都存 Bronze（`source_key=DS01`），網址中的金鑰遮成 `***`，並確認原始檔內不含金鑰。

## 2. DS01 Transform 規則（逐筆，依序檢查，第一個失敗的原因寫進隔離區）

1. `CropCode` 空白或 `-` → 休市列，`DQ-09 market_closed_or_blank_code`，不進 silver、不補零。
2. `TransDate` 民國轉西元失敗 → `DQ-01 invalid_date`；早於 2024-01-01 或晚於 2026-11-30 → `DQ-01 date_out_of_range`。
3. `MarketCode` 不是 109／104 → `DQ-03 market_not_in_scope`。
4. 代碼用白名單＋有效期間對應（共用規格第 5 節）→ 失敗原因 `DQ-02 code_not_in_whitelist`／`mapping_not_approved`／`code_excluded`／`outside_code_valid_period`。
   - 注意：同一品項的代碼會隨年份改（例如花椰菜 FB11 到 2024-05-14、FB1 從 2024-05-15 起），所以一定要看有效期間。
5. 五個數值任一空白 → `DQ-15 missing_value`；價格負 → `DQ-04 negative_price`；量負 → `DQ-05 negative_volume`。
6. 不符合 上價 ≥ 中價 ≥ 下價 → `DQ-06 upper_middle_lower_order`；平均價不在下價與上價之間 → `DQ-07 avg_outside_low_up`。
7. 主鍵 `trade_date + market_code + crop_code`：內容完全相同只留一筆；不同 → 兩筆都隔離 `DQ-08 duplicate_key_different_values`。

欄位對應：`trade_date`＝西元日期；`roc_date`＝原值；`market_name` 統一寫 `臺北一`／`臺北二`（用 markets 表，不用官方的 `台北一`）；`product_id`、`origin`、`series_role`、`in_domestic_total`、`is_benchmark` 全部取自對照表那一列；`volume_kg`＝`Trans_Quantity`；`revision_no`＝1。

隔離檔：`etl\data\quarantine\market_prices_quarantine.csv`，8 個欄位照共用規格第 7 節；`record_pk`＝`TransDate|MarketCode|CropCode` 原值。沒有隔離資料也要交只有標題列的空檔。

## 3. DS09 休市日

- 來源：臺北市資料大平臺「臺北市批發市場休市日」 https://data.taipei/dataset/detail?id=df9562f0-bd6b-4658-a76b-736294a555d9
- 一個 CSV（UTF-8），欄位：`編號、民國年、西元年、月、日、市場名稱`。不需要金鑰。官方每年換檔，所以**不要寫死下載檔網址**。
- 取得方式（2026-12-16 決定，用 data.taipei 前台 API；這是負責人核准的例外，見共用規格第 9 節）：
  1. `GET https://data.taipei/api/frontstage/tpeod/dataset.view?id=df9562f0-bd6b-4658-a76b-736294a555d9`
  2. 回應 JSON 的 `payload.resources` 是資源清單，取 `file_format` 為 `CSV` 的那一筆。
  3. 下載網址＝`https://data.taipei` ＋ 該筆的 `url`（把 `\/` 換成 `/`）。下載的原始位元組存 Bronze（`source_key=DS09`），`url` 欄記這個下載網址。
  4. 找不到 CSV 資源 → 停止，執行紀錄記 `FAILED`，回報負責人到網頁確認。
- `published_at`＝該資源的 `last_modified`（臺北時間，補上 `+08:00`）；沒有就空白。
- Transform：
  1. 只取 `市場名稱＝臺北市果菜批發市場`（家禽、魚類、花卉不要）。
  2. 日期用西元年＋月＋日組成，並確認 `民國年 + 1911 = 西元年`；不合法 → 隔離 `DQ-01 invalid_date`。
  3. 只留 2024-01-01～2026-11-30（官方檔含整年與未來已公告的休市日，2026-12-01 以後的過濾掉，不算隔離）。
  4. 每個休市日展開成兩列：`109 臺北一`、`104 臺北二`（同一份休市表同時適用兩個市場）；`source_market_name`＝`臺北市果菜批發市場`。
  5. 主鍵 `closure_date + market_code`，重複只留一筆。
  6. 隔離檔：`etl\data\quarantine\market_closures_quarantine.csv`（欄位照共用規格第 7 節，`record_pk`＝`西元年-月-日` 原值）；別的市場是過濾、不算隔離。沒有隔離資料也要交空檔。
- 和行情核對（DQ-09）：休市日卻有交易 → 警告；非休市日卻沒有任何交易 → 列出（可能漏抓或臨時休市）。

## 4. 驗收標準

- `python spec\validate\validate_outputs.py --data etl\data --group A` 沒有 ERROR。
- `market_prices` 約 3 萬列；45 個代碼中若有完全沒資料的，要能說明是真的沒交易，而不是漏抓。
- `market_closures`：2024-01-01 到 2026-11-30 有 **219** 個休市日（12/16 依 data.taipei 官方檔計算），每市場各一列，共 **438** 列；12/15 實測兩市場的無交易日和休市日完全一致。
- 抽 3 天回農業部網頁或 API 核對價格與交易量。
- 原始檔、URL、執行紀錄裡都找不到金鑰。

## 5. 給 AI agent 的提示詞（整段貼上）

```
你要幫我寫 Agri-Wire MVP 的 A 組 ETL（行情 DS01、休市日 DS09），語言 Python 3.12。
請先完整閱讀 agri-wire repo 的 spec\ 資料夾（規格包）：README.md、00_共用規格.md、A_行情與休市.md、schema.sql、交付清單.md、config\ 與 templates\ 底下的檔案。
規則：
1. 規格是唯一依據。規格沒寫到、或兩處說法不一致時，先停下來問我，不要自己猜，也不要擅自擴大範圍。
2. 程式放在 etl\group_a\，並在該資料夾的 README.md 寫清楚執行順序、需要的人工檔、用到的環境變數名稱；輸出放在 etl\data\ 底下，結構、檔名、欄位、型態、CSV 格式完全照 00_共用規格.md 與 schema.sql；隔離檔照 00_共用規格.md 第 7 節（8 欄，沒有隔離資料也要輸出空檔）；交付內容照 交付清單.md。
3. 金鑰只從 etl\.env 的 MOA_API_KEY 讀；不可寫進程式、原始檔、URL 紀錄、執行紀錄或回覆給我的訊息。你不需要看到金鑰值。
4. 不可呼叫未公開的內部端點、不可繞過驗證碼或限制、不可修改 spec\ 底下任何檔案（含 config\ 的對照表）。
5. 原始回應先存 Bronze 再解析；Bronze 不可覆寫。
6. 程式分成 extract 與 transform 兩支（行情、休市各一組），可以重跑；每支都寫 etl_runs。
7. 寫完後：先用少量代碼與一個月試跑，給我看筆數與隔離原因統計；我同意後再跑全量。
8. 最後執行 python spec\validate\validate_outputs.py --data etl\data --group A，把結果貼給我；有 ERROR 就修到沒有為止，WARN 要逐條說明原因。
請先列出你的實作計畫和你看不懂或覺得有疑問的地方，等我確認再開始寫程式。
```
