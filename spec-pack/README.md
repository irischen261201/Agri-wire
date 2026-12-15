# Agri-Wire MVP ETL 規格包（2026-12-15）

這個資料夾給三位組員「自己寫」ETL 用，裡面**沒有**答案程式。
完整可執行的 ETL（agri-wire-etl.zip）是負責人的解答，用來產生標準答案和驗收。

## 內容

| 檔案 | 用途 |
|---|---|
| `00_共用規格.md` | 三組都要遵守的規則：資料夾結構、Bronze 存證、執行紀錄、隔離區、型態、金鑰 |
| `A_行情與休市.md` | A 組：DS01 行情、DS09 休市日 |
| `B_主資料_供苗_氣象.md` | B 組：主資料、DS02 供苗、DS07 歷史氣象（含「有空再做」的 CODiS 下載） |
| `C_貿易與颱風.md` | C 組：GA30 貿易、DS05 歷史颱風、DS06 颱風警報快照 |
| `schema.sql` | 清洗後資料表的**唯一標準**（欄位名稱、型態、主鍵、約束） |
| `config/` | 已決定的對照表與種子資料（代碼白名單、商品、市場、測站、DS05 抄錄範本），直接讀，不要改 |
| `validate/validate_outputs.py` | 驗收腳本：檢查你的產出是否符合規格 |

## 怎麼用

1. 讀 `00_共用規格.md` 和你那一組的規格。
2. 自己寫程式，或把規格交給自己的 AI agent：每組規格最後有一段「給 AI agent 的提示詞」，整段貼上，並把整個 spec-pack 資料夾給它讀。
3. 跑完後自己先驗收：
   ```
   python validate\validate_outputs.py --data 你的\data --group A
   ```
   ERROR 要全部修掉；WARN 請看懂原因（例如真的沒有交易的代碼）。
4. 把 `data\` 交給負責人。負責人會用解答的輸出逐表比對：
   ```
   python validate\validate_outputs.py --data 組員\data --group A --reference 解答\data\silver --report A組驗收.md
   ```

## 規則有疑問時

規格沒寫到的地方**不要自己猜**，在群組問負責人。AI agent 也一樣：提示詞已經要求它遇到不明確的地方先停下來問你。
