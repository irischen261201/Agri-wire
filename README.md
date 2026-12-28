# 蔬果小道（Agri-Wire）MVP ETL

把農業部、北農、關務署、氣象署的官方資料，整理成儀表板可以直接用的清洗後資料表。
資料期間三組一律 **2024-01-01～2026-11-30**（月資料到 2026-11；DS06 警報快照除外）。

## 相關 repo

| repo | 放什麼 |
|---|---|
| Agri-wire（這裡） | ETL 程式、資料規格、官方原始資料與清洗後資料表 |
| [Agri-wire-front](https://github.com/irischen261201/Agri-wire-front) | 網站、手機 App、API 與推播程式，讀取這裡的資料 |

線上網站：<https://irischen261201.github.io/Agri-wire-front/>

## 資料夾結構

```
agri-wire/
├─ README.md                 本檔：結構與繳交流程
├─ .gitignore                擋 .env、inbox、__pycache__
├─ .gitattributes            資料檔不轉換換行，bronze 原始檔保持原樣
├─ .github\pull_request_template.md   PR 要填的內容
├─ spec\                     規格包（負責人維護，組員只讀不改）
│  ├─ 00_共用規格.md、A_行情與休市.md、B_主資料_供苗_氣象.md、C_貿易與颱風.md
│  ├─ 交付清單.md            每組要交哪些檔、筆數、交件前自我檢查
│  ├─ schema.sql             13 張清洗後資料表的唯一標準
│  ├─ config\                代碼白名單、商品、市場、測站、颱風抄錄範本
│  └─ validate\validate_outputs.py   驗收腳本
└─ etl\
   ├─ .env.example           只有變數名稱；複製成 .env 再填值，.env 不進 Git
   ├─ requirements.txt
   ├─ group_a\               A 組程式（Sam）：DS01 行情、DS09 休市日
   ├─ group_b\               B 組程式（Iris）：主資料、DS02 供苗、DS07 歷史氣象
   ├─ group_c\               C 組程式（Peggy）：GA30 貿易、DS05 颱風、DS06 警報快照
   └─ data\
      ├─ inbox\<來源>\       人工下載的檔先放這裡（不進 Git；程式原封不動複製到 bronze）
      ├─ bronze\<來源>\<抓取時間>\   原始檔，原封不動（進 Git）
      └─ silver\             清洗後資料表，一張表一個檔（進 Git）
```

每組只交三樣：程式（`group_x\`）、silver、bronze（2026-12-17 決定取消執行紀錄與隔離檔）。
- `<來源>`：DS01、DS02、DS05、DS06、DS07、DS09、GA30；`<抓取時間>`＝`YYYYmmddTHHMMSS`（臺北時間），每次執行開新資料夾，不覆寫。
- 人工下載檔放 `inbox\ga30\`、`inbox\codis\`、`inbox\ds05\`，保持官方原檔名。
- 沒通過檢查的資料直接排除、不進 silver；排除筆數與原因寫在自己那組 README 的「已知限制」。
- 詳細說明見 `spec\00_共用規格.md` 第 2 節。

三組的程式各放自己的 `group_x\`，產出的檔名用表名、bronze 用來源代號分資料夾，彼此不會重複，所以三組共用同一個 `etl\data\`。
A、C 組驗收時會用到 B 組產出的主資料，所以 **B 組的主資料要最先合併**。

## 繳交流程

1. **取得權限**：負責人把你加為 repo 協作者。第一次先 `git clone`。
2. **等開始通知**：B 組主資料要先合併進 main（預計 12/17）。A、C 組等負責人在群組通知合併完成後才開始。
3. **開自己的分支**：從最新的 main 開，名稱用 `group-a`、`group-b`、`group-c`。
   ```
   git checkout main
   git pull
   git checkout -b group-a
   ```
4. **只改自己的東西**：`etl\group_x\` 的程式，以及交付清單裡列給你那組的 data 檔。不要改 `spec\`、不要動別組的檔。
5. **本機驗收**，ERROR 要是 0：
   ```
   python spec\validate\validate_outputs.py --data etl\data --group A
   ```
6. **確認沒有金鑰**再提交：
   ```
   git status                 確認 .env 沒有出現在清單裡
   git grep -n -i "api_key="  網址裡的金鑰要遮掉，不能出現真的值
   ```
7. **推上去、開 PR 到 main**：PR 範本會自動帶出，填組別、驗收輸出、自我檢查。
8. **負責人審核**：用解答比對（解答不在這個 repo）。有問題會在 PR 留言，你在同一個分支修好再推，PR 會自動更新。
9. **合併**：負責人通過後合併。之後要補資料，從最新 main 再開分支、再開一次 PR。

## 規則

- **金鑰**：`MOA_API_KEY`、`CWA_API_KEY`、`DATABASE_URL` 只放 `etl\.env`。不可寫進程式、原始檔、網址、PR 或聊天。萬一推上去了，立刻告訴負責人換金鑰，刪檔不夠（Git 歷史還留著）。
- **原始檔**：bronze 不可改名、不可用 Excel 開啟另存、不可覆寫。
- **檔案大小**：GitHub 單檔超過 50 MB 會警告、超過 100 MB 會拒收。遇到時先問負責人，不要自己拆檔或改格式。
- **規格沒寫到的地方不要自己猜**，在群組問負責人。
