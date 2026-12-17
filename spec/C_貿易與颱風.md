# C 組：貿易 GA30＋歷史颱風 DS05＋颱風警報快照 DS06

先讀 `00_共用規格.md`。產出：`monthly_imports`、`countries`、`typhoon_events`、`typhoon_warning_snapshots`（欄位以 `schema.sql` 為準）。
**開始時間**：等 B 組主資料合併進 main、負責人在群組通知後才開始（預計 12/17）。開始前先 `git checkout main`、`git pull`，再開自己的分支。
清洗貿易時讀 B 組合併進來的 `etl\data\silver\product_code_maps.csv`、`products.csv`，或直接讀 `spec\config\` 的種子檔（內容相同）。

## 0. 分工：哪些人工做、哪些自己寫程式、哪些直接執行

| 類別 | 項目 | 誰做 |
|---|---|---|
| 人工（不寫程式） | GA30 匯出 3 個 CSV（第 1 節）、颱風抄錄（第 3 節） | Iris（12/17 完成），把檔交給 Peggy，Peggy 放進 `etl\data\inbox\ga30\`、`etl\data\inbox\ds05\` |
| 人工（不寫程式） | 颱風抄錄逐筆複核與核准（第 3 節第 5、6 步） | Peggy |
| **自己寫程式**（放 `etl\group_c\`） | GA30 登記：inbox → Bronze＋`source_documents_GA30`（`step=register`） | Peggy |
| **自己寫程式** | GA30 清洗：→ `monthly_imports`、`countries`、隔離檔（`step=transform`） | Peggy |
| **自己寫程式** | DS05 登記與清洗：→ `typhoon_events`、隔離檔 | Peggy |
| **自己寫程式** | DS06 抓快照（`step=extract`）與清洗 → `typhoon_warning_snapshots` | Peggy |
| **直接執行，不用寫** | 驗收：`python spec\validate\validate_outputs.py --data etl\data --group C` | Peggy 交件前跑；負責人提供，不可修改 |

`--end-month` 是驗收腳本的參數，你的程式不用做這個參數，截止月份固定 2026-11。每支自己寫的程式都要寫 etl_runs。

## 1. GA30 貿易：人工下載（有圖形驗證碼，只能人工；Iris 負責）

1. 打開關務署「海關進出口統計 綜合查詢 GA30」 https://portal.sw.nat.gov.tw/APGA/GA30
2. 設定：
   - 進出口別：只勾「進口總值(含復進口)」
   - 資料週期：按月；期間分三次下載：113/1–113/12、114/1–114/12、115/1–115/11
   - 貨品別：指定貨品號列，填 8 個號列（`spec\config\product_code_map_seed.csv` 裡 `code_system=CCC` 且不是 excluded 的）：
     `07039000001,07041000007,07049010008,07049090902,08051020001,08051091005,08081000002,08092900000`
     （乾橙 0805.10.30／.92 與酸櫻桃 0809.21 已決定不下載）
   - 國家別：全部國家（不要勾合計）
   - 統計值：金額(美元)、金額(新臺幣)、重量(公斤)
   - 輸出：CSV，填驗證碼送出
3. **不要用 Excel 開啟另存**（會改編碼、號列開頭的 0 會掉）。改名 `GA30_import_113.csv` 等，放進 `etl\data\inbox\ga30\`。
4. 不可寫程式繞過驗證碼。

## 2. GA30 Transform 規則

- 登記：inbox 的檔登記進 Bronze（`source_key=GA30`、`data_mode=manual_verified`）。清洗時處理**歷來登記過的全部檔**（人工下載分好幾次）。
- 編碼 Big5，用 `cp950` 讀。第一列標題必須**完全等於**：
  `進出口別,日期,貨品號列,中文貨名,英文貨名,國家,美元(千元),新臺幣(千元),重量(公斤)`；不同就整檔停下、記錄錯誤。
- 逐列：
  0. 欄位數和標題不同 → 隔離 `SCHEMA column_count`。
  1. 進出口別不是 `進口總值(含復進口)` → 隔離 `SCHEMA not_import_flow`。
  2. 號列空白、國家是空白或「合計／總計／全部國家／總值」→ 丟棄（DQ-11，不收合計列）。
  3. 日期 `113年1月` → `trade_month`＝`2024-01-01`、`roc_month` 存原值；格式錯 → 隔離 `DQ-01 invalid_month`；早於 2024-01 或晚於 2026-11 → 隔離 `DQ-01 month_out_of_range`。
  4. 號列當 11 碼字串，用白名單＋有效期間對應（日期用 trade_month）→ 失敗原因同 A 組 DQ-02。
  5. 金額、重量去掉千分位逗號後轉 Decimal；空白或不是數字 → 隔離 `DQ-15 missing_value`；負數 → 隔離 `DQ-04 negative_value`。
  6. 單位（DQ-10）：`value_usd`＝美元(千元)×1000、`value_twd`＝新臺幣(千元)×1000（元）；原值另存 `value_usd_k_raw`、`value_twd_k_raw`；`net_weight_kg`＝重量(公斤)，不換算。
  7. `commodity_name_zh` 用**對照表的 code_name**，不用檔案的中文貨名（檔案有缺字，例如「韮」變「?」）。
  8. `flow`＝`IMPORT`；`revision_status` 空白（匯出檔沒有初步／正式欄位，不可自己填）；`revision_no`＝1。
  9. 主鍵 `trade_month + commodity_code + country_name_zh`：完全相同只留一筆；不同 → 兩筆都隔離 `DQ-08 duplicate_key_different_values`（可能是官方修訂）。
  10. 隔離檔：`etl\data\quarantine\monthly_imports_quarantine.csv`（欄位照共用規格第 7 節，`record_pk`＝`日期|貨品號列|國家` 原值）。沒有隔離資料也要交空檔。
- `countries.csv`：monthly_imports 出現過的全部國家名稱（去重、排序）。
- 執行結束印出每個號列「N/35 個月有資料」。沒有進口的月份官方不會有列，屬正常（例如鮮橙 0805.10.20 只在 3/1–9/30 進口）；整年都沒有多半是下載漏填。

## 3. DS05 歷史颱風：人工抄錄

氣象署颱風資料庫的公開頁沒有 CSV，只能抄錄。範圍：海上警報發布日在 2024-01-01～2026-11-30 的颱風（2026-12-16 決定固定截止）。2026-12-15 查詢時共 14 個（最後一個薔琵在 2026-10 解除警報，截止日前後沒有新颱風）：
- 2024（4）：凱米 GAEMI、山陀兒 KRATHON、康芮 KONG-REY、天兔 USAGI
- 2025（5）：丹娜絲 DANAS、薇帕 WIPHA、楊柳 PODUL、樺加沙 RAGASA、鳳凰 FUNG-WONG
- 2026（5）：巴威 BAVI、紅霞 NOUL、白海豚 DOLPHIN、沙德爾 SAUDEL、薔琵 CHAMPI

抄錄步驟（約 2–3 小時，含複核；Iris 抄錄、Peggy 複核）：
1. 打開 https://rdc28.cwa.gov.tw/TDB/public/warning_typhoon_list/ ，年份選 2024 查詢；再查 2025、2026。數量和上面不一致請回報。
2. 點進每個颱風的詳細頁（`typhoon_detail?typhoon_id=` 加 6 位數編號，例 202418）。抄：編號、中文名、英文名、侵臺路徑分類、海上警報發布時間、陸上警報發布時間、陸上警報解除時間、海上警報解除時間、發布報數。
3. 複製 `spec\config\typhoon_events_manual_template.csv` 到 `etl\data\inbox\ds05\typhoon_events_YYYYMMDD.csv`，用 Excel 填，存成「CSV UTF-8（逗號分隔）」。
4. 格式：時間 `2024-09-29 08:30`（臺北時間，照頁面）；只發海上警報的颱風，陸上兩欄留空；路徑分類頁面是「---」就照抄；`detail_url` 貼詳細頁網址；`transcribed_by`、`transcribed_at` 填抄錄人與日期；`review_status`、`reviewed_by`、`reviewed_at` 先空白。
5. Peggy 逐筆對照頁面複核（抄錄人是 Iris，複核要換人）。
6. 核准：Peggy 確認後把 `review_status` 改 `APPROVED`、填 `reviewed_by`、`reviewed_at`，**另存新檔名**再登記。同一颱風以最後登記的檔為準。

範例列（山陀兒，已對照詳細頁）：
```
202418,山陀兒,KRATHON,7,2024-09-29 08:30,2024-09-30 02:30,2024-10-04 05:30,2024-10-04 05:30,40,https://rdc28.cwa.gov.tw/TDB/public/typhoon_detail?typhoon_id=202418,王小明,2026-12-16,,,,
```

## 4. DS05 Transform 規則

- 登記：`source_key=DS05`、`data_mode=manual_verified`。處理歷來登記的全部檔，依 retrieved_at 由舊到新，同一 typhoon_id 新的覆蓋舊的。
- 檔案缺範本欄位 → 整檔略過並警告。
- 每列檢查（任一失敗 → 隔離 `typhoon_events_quarantine.csv`，寫明原因）：
  1. typhoon_id 為 6 位數 YYYYNN，年份 ≥ 2024。海上警報發布日晚於 2026-11-30 的颱風略過（不算隔離）。
  2. 時間格式 `YYYY-MM-DD HH:MM`；海上發布、海上解除必填；陸上發布與解除要同時有或同時空。
  3. 時間順序：海上發布 ≤ 陸上發布 ≤ 陸上解除 ≤ 海上解除。
  4. report_count 正整數；path_class 是 1–9 或 `---`。
  5. review_status 空白當 `PENDING_REVIEW`；只能是 `PENDING_REVIEW`／`APPROVED`／`REJECTED`；`APPROVED` 必須有 reviewed_by。
  - 隔離檔欄位照共用規格第 7 節，`record_pk`＝typhoon_id，`raw_json`＝抄錄檔那一列。一列有多個錯誤時全部列出，`reason` 用 `; ` 串接：
    | 檢查 | reason |
    |---|---|
    | typhoon_id 格式或年份 | `DQ-01 invalid_typhoon_id` |
    | 時間格式 | `DQ-01 invalid_time_format` |
    | 時間順序 | `DQ-01 time_order` |
    | 海上發布、解除沒填 | `DQ-15 missing_sea_warning_time` |
    | 陸上發布、解除只填一個 | `DQ-15 land_warning_pair_incomplete` |
    | report_count 不是正整數 | `DQ-15 invalid_report_count` |
    | path_class 不是 1–9 或 `---` | `DQ-15 invalid_path_class` |
    | review_status 不認得 | `DQ-15 invalid_review_status` |
    | APPROVED 沒填 reviewed_by | `DQ-15 approved_without_reviewer` |
  - 沒有隔離資料也要交空檔。
- 輸出：時間轉成含 +08:00 的 ISO；`path_class` 的 `---` 存空值。
- **D0 與分析範圍（12/15 決定）**：
  - 有陸上警報：`event_type=SEA_AND_LAND`、`d0_date`＝陸上警報發布日、`in_event_analysis=true`、`analysis_note` 空白。
  - 只有海上警報：`event_type=SEA_ONLY`、`d0_date` 空值、`in_event_analysis=false`、`analysis_note`＝「只發布海上警報，未發布陸上警報，不納入颱風事件分析」。這些颱風仍要留在表裡。
- 儀表板與預警只能用 `APPROVED` 的事件。執行結束印出各年颱風數與待核准清單。

## 5. DS06 颱風警報快照

- 端點：`GET https://opendata.cwa.gov.tw/api/v1/rest/datastore/W-C0034-001?format=JSON`
- 授權碼放 HTTP 標頭 `Authorization: <CWA_API_KEY>`（**不放網址**）；確認原始檔與紀錄都不含授權碼。401／403 → 停止並提示檢查金鑰；429／5xx 退避重試 3 次。
- 回應：`{"success": "true", "result": {...}, "records": {...}}`。公報物件在 `records` 底下，每則有 `event`（颱風）、`category`、`urgency`、`severity`、`certainty`、`eventCode`（物件，取 `value`）、`effective`、`onset`、`expires`、`senderName`、`headline`、`description`（物件，`section` 陣列，每段有 `title`、`value`）等。官方層級可能調整，建議遞迴找出所有含 `event` 或 `headline` 的物件，不要寫死路徑。
- 每次執行只抓**當下**狀態，存一個 Bronze 檔（`source_key=DS06`、`verified_live`）。歷史警報一律以 DS05 為準。快照記錄抓取當下的狀態，是 2026-11-30 固定截止的唯一例外。
- Transform（處理全部快照）：每則公報一列；`snapshot_at`＝該快照 retrieved_at；`info_seq` 從 1 起；`description_text`＝各段「標題：內容」逐行串接；`typhoon_name` 在公報內找得到 `cwa_typhoon_name` 或 `typhoon_name` 才填。`success` 不是 true → 警告略過。沒有公報的快照不產生列（12 月通常是空的或只剩一則「解除颱風警報」，都正常）。

## 6. 驗收標準

- `python spec\validate\validate_outputs.py --data etl\data --group C` 沒有 ERROR。
- monthly_imports：8 個號列，2024-01 到 2026-11；抽 2 個月回 GA30 網頁核對重量與金額。
- typhoon_events：14 列（2024＝4、2025＝5、2026＝5），全部 APPROVED 後才算完成。
- typhoon_warning_snapshots：至少有一次快照紀錄（可以是 0 列公報，但 etl_runs 要有紀錄）。
- 原始檔、URL、執行紀錄裡都找不到授權碼。

## 7. 給 AI agent 的提示詞（整段貼上）

```
你要幫我寫 Agri-Wire MVP 的 C 組 ETL（貿易 GA30、歷史颱風 DS05、颱風警報快照 DS06），語言 Python 3.12。
請先完整閱讀 agri-wire repo 的 spec\ 資料夾（規格包）：README.md、00_共用規格.md、C_貿易與颱風.md、schema.sql、交付清單.md、config\ 與 templates\ 底下的檔案。
規則：
1. 規格是唯一依據。規格沒寫到、或兩處說法不一致時，先停下來問我，不要自己猜，也不要擅自擴大範圍。
2. 程式放在 etl\group_c\，並在該資料夾的 README.md 寫清楚執行順序、需要的人工檔、用到的環境變數名稱；輸出放在 etl\data\ 底下，結構、檔名、欄位、型態、CSV 格式完全照 00_共用規格.md 與 schema.sql；隔離檔照 00_共用規格.md 第 7 節（8 欄，沒有隔離資料也要輸出空檔）；交付內容照 交付清單.md。
3. GA30 匯出檔與 DS05 抄錄檔是人工做好、我放進 etl\data\inbox\ 的檔，你只寫登記與清洗程式；不可寫程式繞過 GA30 驗證碼或爬颱風資料庫。
4. 授權碼只從 etl\.env 的 CWA_API_KEY 讀，放在 HTTP 標頭；不可寫進程式、原始檔、URL 紀錄、執行紀錄或回覆給我的訊息。你不需要看到金鑰值。
5. config\ 的對照表只能讀，不可修改（spec\ 底下任何檔案都不可修改）。
6. 原始資料先存 Bronze 再解析；Bronze 不可覆寫；每支程式都寫 etl_runs，可以重跑。
7. 先做 GA30，給我看每個號列的月份覆蓋與隔離原因統計；DS05 等我給你抄錄檔再清洗；DS06 跑一次快照給我看。
8. 最後執行 python spec\validate\validate_outputs.py --data etl\data --group C，把結果貼給我；有 ERROR 就修到沒有為止，WARN 要逐條說明原因。
請先列出你的實作計畫和你看不懂或覺得有疑問的地方，等我確認再開始寫程式。
```
