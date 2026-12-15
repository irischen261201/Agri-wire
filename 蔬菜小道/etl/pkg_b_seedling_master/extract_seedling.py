"""B 組 步驟 B2：Extract 供苗（DS02，農業部 TransService API）。

MVP 三份（使用者 2026-12-15 決定，不做青花菜）：
  甘藍 KAKZOiDQJfKu、結球白菜 DuWpLuFvskjJ、花椰菜（白花椰菜）i3P7o2A3u40H
注意：這個 API **不能帶 api_key**，帶了會回空陣列。每次都回傳全部歷史，113 年前的在 Transform 才濾掉。

執行：python -m pkg_b_seedling_master.extract_seedling
"""
from __future__ import annotations

import json
import time

import requests

from common.bronze import EtlRun, load_code_map, now_iso, save_bronze

API = "https://data.moa.gov.tw/Service/OpenData/TransService.aspx"
PARSER_VERSION = "ds02-extract-1.0"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Agri-Wire-ETL/1.0"}


def main() -> None:
    code_map = load_code_map("MOA_SEEDLING")
    with EtlRun("DS02", "extract") as run:
        for unit_id, rows in sorted(code_map.items()):
            m = rows[0]
            if m["mapping_status"] != "approved" or m["series_role"] == "excluded":
                continue
            retrieved_at = now_iso()
            r = None
            for attempt in range(1, 5):
                try:
                    r = requests.get(API, params={"UnitId": unit_id, "IsTransData": "1"},
                                     headers=HEADERS, timeout=120)
                    if r.status_code == 200:
                        break
                except requests.RequestException:
                    pass
                time.sleep(2 ** attempt)
            if r is None or r.status_code != 200:
                run.warn(f"{unit_id} 下載失敗 HTTP {getattr(r, 'status_code', '連線錯誤')}")
                continue
            data = json.loads(r.content.decode("utf-8-sig"))
            if not isinstance(data, list) or not data:
                run.warn(f"{unit_id} 回傳不是非空陣列（是否誤帶了 api_key？）")
            save_bronze(run_id=run.run_id, source_key="DS02",
                        file_name=f"{m['product_id']}_{unit_id}.json", content=r.content,
                        url=r.url, retrieved_at=retrieved_at, parser_version=PARSER_VERSION)
            run.rows_in += len(data) if isinstance(data, list) else 0
            print(f"  {m['product_id']} {unit_id}: {len(data)} 筆")
            time.sleep(1)
        run.rows_out = run.rows_in
    print("下一步：python -m pkg_b_seedling_master.transform_seedling --run-id", run.run_id)


if __name__ == "__main__":
    main()
