## 組別
- [ ] A 組（Sam）：DS01 行情、DS09 休市日
- [ ] B 組（Iris）：主資料、DS02 供苗、DS07 歷史氣象
- [ ] C 組（Peggy）：GA30 貿易、DS05 歷史颱風、DS06 颱風警報快照

## 這次交了什麼
（例如：完成 DS01 全部代碼；DS07 只到 2025-06，缺哪些月）

## 驗收結果
執行：`python spec\validate\validate_outputs.py --data etl\data --group ?`
```
（把完整輸出貼在這裡）
```
- WARN 逐條說明原因：

## 交件前自我檢查（照 spec\交付清單.md）
- [ ] 驗收 ERROR＝0
- [ ] 只改了自己那組的 `etl\group_?\` 和自己那組的 data 檔，沒動 `spec\` 和別組的檔
- [ ] 程式放在 `etl\group_?\`，該資料夾的 README 寫了執行步驟
- [ ] README「已知限制」寫了排除筆數與原因
- [ ] bronze 原始檔都在 `bronze\<來源>\<抓取時間>\`，沒有改名、沒有用 Excel 另存；inbox 沒進 Git
- [ ] 沒有 `.env`；`git grep` 搜尋不到金鑰字串
- [ ] 抽查過官方網頁（A：2 天行情；B：2 個旬供苗與 2 天氣象；C：2 個月貿易）
