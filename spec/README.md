# Agri-Wire MVP ETL 規格包（2026-12-15）

這個資料夾給三位組員「自己寫」ETL 用，裡面**沒有**答案程式。

資料期間三組一律 **2024-01-01～2026-11-30**（2026-12-16 決定固定截止；DS06 警報快照除外）。
完整可執行的 ETL（agri-wire-etl.zip）是負責人的解答，用來產生標準答案和驗收。

## 內容

| 檔案 | 用途 |
|---|---|
| `00_共用規格.md` | 三組都要遵守的規則：資料夾結構、Bronze 存證、執行紀錄、隔離區、型態、金鑰 |
| `A_行情與休市.md` | A 組：DS01 行情、DS09 休市日 |
| `B_主資料_供苗_氣象.md` | B 組：主資料、DS02 供苗、DS07 歷史氣象（含 CODiS 人工下載，Iris 負責） |
| `C_貿易與颱風.md` | C 組：GA30 貿易、DS05 歷史颱風、DS06 颱風警報快照 |
| `schema.sql` | 清洗後資料表的**唯一標準**（欄位名稱、型態、主鍵、約束） |
| `spec\config\` | 已決定的對照表與種子資料（代碼白名單、商品、市場、測站、DS05 抄錄範本），直接讀，不要改 |
| `validate\validate_outputs.py` | 驗收腳本：檢查你的產出是否符合規格 |
| `交付清單.md` | 每組要交哪些檔、筆數、為什麼要交，以及交件前自我檢查 |
| `spec\templates\quarantine\` | 6 個隔離檔範本（只有標題列）；沒有隔離資料時直接複製交出 |

## 怎麼用

這份規格包放在 agri-wire repo 的 `spec\` 資料夾。程式和資料都透過 GitHub 交（分支 → PR），完整步驟見 repo 根目錄的 `README.md`。

1. 讀 `00_共用規格.md` 和你那一組的規格。
2. 自己寫程式，或把規格交給自己的 AI agent：每組規格最後有一段「給 AI agent 的提示詞」，整段貼上，並讓它讀整個 `spec\` 資料夾。程式放 `etl\group_a\`（B、C 組換成自己的），產出放 `etl\data\`。
3. 跑完後在 repo 根目錄自己先驗收：
   ```
   python spec\validate\validate_outputs.py --data etl\data --group A
   ```
   ERROR 要全部修掉；WARN 請看懂原因（例如真的沒有交易的代碼）。
4. 對照 `交付清單.md` 確認檔案都齊了，從自己的分支（`group-a` 等）開 PR 到 main，把驗收輸出貼在 PR 裡。負責人會用解答的輸出逐表比對（解答不在 repo 裡）：
   ```
   python spec\validate\validate_outputs.py --data etl\data --group A --reference 解答\data\silver --report A組驗收.md
   ```

## 規則有疑問時

規格沒寫到的地方**不要自己猜**，在群組問負責人。AI agent 也一樣：提示詞已經要求它遇到不明確的地方先停下來問你。
