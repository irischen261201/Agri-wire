"""C 組 步驟 C7：抓「當下」的颱風警報快照（DS06，氣象署開放資料 W-C0034-001）。

- 只抓執行當下的狀態；歷史警報一律以 DS05 為準（使用者決定）。
- 12 月通常沒有警報，回應可能是空的或只剩最後一則「解除」公報，這是正常的。
- 金鑰放 etl/.env 的 CWA_API_KEY，放在 HTTP 標頭 Authorization 傳送，不放網址，也不會寫進檔案。

執行：python -m pkg_c_trade.extract_typhoon_warning
之後：python -m pkg_c_trade.transform_typhoon_warning
"""
from __future__ import annotations

import time

import requests

from common.bronze import EtlRun, load_env, now_iso, save_bronze

URL = "https://opendata.cwa.gov.tw/api/v1/rest/datastore/W-C0034-001"
PARSER_VERSION = "w-c0034-001-1.0"


def main() -> None:
    key = load_env("CWA_API_KEY")
    with EtlRun("DS06", "extract") as run:
        run.secret = key
        for attempt in range(3):
            resp = requests.get(URL, params={"format": "JSON"},
                                headers={"Authorization": key}, timeout=60)
            if resp.status_code in (401, 403):
                raise SystemExit(f"HTTP {resp.status_code}：金鑰錯誤或未授權，請檢查 .env 的 CWA_API_KEY")
            if resp.status_code == 429 or resp.status_code >= 500:
                time.sleep(10 * (attempt + 1))
                continue
            resp.raise_for_status()
            break
        else:
            raise SystemExit("重試 3 次仍失敗")
        retrieved = now_iso()
        save_bronze(run_id=run.run_id, source_key="DS06",
                    file_name=f"W-C0034-001_{retrieved[:19].replace(':', '')}.json",
                    content=resp.content, url=resp.url, retrieved_at=retrieved,
                    parser_version=PARSER_VERSION, secret=key)
        run.rows_in = run.rows_out = 1
        print("  已存快照。下一步：python -m pkg_c_trade.transform_typhoon_warning")


if __name__ == "__main__":
    main()
