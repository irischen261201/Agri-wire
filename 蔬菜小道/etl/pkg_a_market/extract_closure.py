"""A 組 步驟 A3：Extract 市場休市日（DS09，臺北市資料大平臺「臺北市批發市場休市日」）。

2026-12-15 使用者決定加入 MVP：用來分辨「休市」和「缺資料」（DQ-09）。
  - 來源：https://data.taipei/dataset/detail?id=df9562f0-bd6b-4658-a76b-736294a555d9
  - 一個 CSV（UTF-8），欄位：編號、民國年、西元年、月、日、市場名稱；每年更新一次
  - 「臺北市果菜批發市場」同時適用臺北一（109）與臺北二（104）。
    12/15 實測：2024-01-01 到 2026-12-14 的 222 個休市日，和兩市場行情的無交易日完全一致。
  - 不需要金鑰。資源網址由資料集說明 API 取得，不寫死下載檔 id（官方每年換檔）。

執行：python -m pkg_a_market.extract_closure
"""
from __future__ import annotations

import requests

from common.bronze import EtlRun, now_iso, save_bronze

DATASET_ID = "df9562f0-bd6b-4658-a76b-736294a555d9"
META_API = f"https://data.taipei/api/frontstage/tpeod/dataset.view?id={DATASET_ID}"
BASE = "https://data.taipei"
PARSER_VERSION = "ds09-extract-1.0"
HEADERS = {"User-Agent": "Agri-Wire-ETL/1.0"}


def main() -> None:
    with EtlRun("DS09", "extract") as run:
        meta = requests.get(META_API, headers=HEADERS, timeout=60)
        meta.raise_for_status()
        resources = (meta.json().get("payload") or {}).get("resources") or []
        csvs = [r for r in resources if (r.get("file_format") or "").upper() == "CSV"]
        if not csvs:
            raise SystemExit("資料集說明裡找不到 CSV 資源，請到 data.taipei 網頁確認")
        res = csvs[0]
        url = BASE + res["url"].replace("\\/", "/")
        retrieved_at = now_iso()
        r = requests.get(url, headers=HEADERS, timeout=120)
        if r.status_code != 200:
            raise SystemExit(f"下載失敗 HTTP {r.status_code}：{url}")
        # 官方的最後修改時間當作 published_at；沒有就留空（DQ-12）
        published = (res.get("last_modified") or "").replace(" ", "T")
        published = published + "+08:00" if published else ""
        save_bronze(run_id=run.run_id, source_key="DS09", file_name="taipei_market_closures.csv",
                    content=r.content, url=url, retrieved_at=retrieved_at,
                    parser_version=PARSER_VERSION, published_at=published)
        run.rows_in = run.rows_out = r.content.decode("utf-8-sig").count("\n") - 1
        print(f"  已下載 {res.get('file_name')}（{run.rows_in} 列，官方更新 {res.get('last_modified')}）")
    print("下一步：python -m pkg_a_market.transform_closure")


if __name__ == "__main__":
    main()
