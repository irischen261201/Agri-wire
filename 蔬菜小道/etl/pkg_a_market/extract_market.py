"""A 組 步驟 A1：Extract 行情（DS01，農業部 AgriProductsTransType API）。

範圍（使用者 2026-12-15 決定）：
  - 市場：臺北一 109、臺北二 104
  - 代碼：product_code_maps.csv 裡 code_system=MOA_MARKET 且 series_role 不是 excluded 的代碼（白名單）
  - 期間：113.01.01 起到昨天，按「民國年」切三段（113、114、115）
  - 每頁 1000 筆，要翻到 Next=false 為止；Start_time 和 End_time 都要給
  - 一定要帶會員金鑰 api_key（沒帶只能拿到第一頁）

執行：python -m pkg_a_market.extract_market            （全部代碼）
      python -m pkg_a_market.extract_market --codes LA1 LA2   （只補抓幾個代碼）
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import time

import requests

from common.bronze import (MVP_START, TZ_TAIPEI, EtlRun, date_to_roc, load_code_map,
                           load_env, now_iso, save_bronze)

API = "https://data.moa.gov.tw/api/v1/AgriProductsTransType/"
MARKETS = ["109", "104"]
PARSER_VERSION = "ds01-extract-1.0"
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Agri-Wire-ETL/1.0",
           "Accept": "application/json"}
SLEEP_S = 0.5          # 每個請求間隔，避免對官方主機太密集
MAX_RETRY = 4


def year_windows(end: dt.date) -> list[tuple[dt.date, dt.date]]:
    """113/1/1 到 end，按西元年切段（等同民國年）。"""
    out, y = [], MVP_START.year
    while dt.date(y, 1, 1) <= end:
        out.append((dt.date(y, 1, 1), min(dt.date(y, 12, 31), end)))
        y += 1
    return out


def get_with_retry(params: dict, key: str) -> requests.Response:
    """timeout／連線錯誤／429／5xx 會退避重試；403 直接停（代表被擋，status=BLOCKED）。"""
    for attempt in range(1, MAX_RETRY + 1):
        try:
            r = requests.get(API, params={**params, "api_key": key}, headers=HEADERS, timeout=120)
        except requests.RequestException as e:
            if attempt == MAX_RETRY:
                raise RuntimeError(f"連線失敗 {params}: {type(e).__name__}") from None
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 403:
            raise RuntimeError(f"HTTP 403（可能是非臺灣網路或金鑰失效），停止：{params}")
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(5 * attempt)
            continue
        return r
    raise RuntimeError(f"重試 {MAX_RETRY} 次仍失敗：{params}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--codes", nargs="*", help="只抓這些代碼（預設白名單全部）")
    ap.add_argument("--end", help="結束日 YYYY-MM-DD（預設昨天）")
    args = ap.parse_args()

    key = load_env("MOA_API_KEY")
    code_map = load_code_map("MOA_MARKET")
    codes = sorted(c for c, rows in code_map.items()
                   if any(r["series_role"] != "excluded" for r in rows))
    if args.codes:
        unknown = set(args.codes) - set(codes)
        if unknown:
            raise SystemExit(f"不在白名單：{unknown}")
        codes = args.codes
    end = dt.date.fromisoformat(args.end) if args.end else dt.datetime.now(TZ_TAIPEI).date() - dt.timedelta(days=1)

    with EtlRun("DS01", "extract") as run:
        run.secret = key
        for code in codes:
            for mc in MARKETS:
                for start, stop in year_windows(end):
                    page = 1
                    while True:
                        params = {"Start_time": date_to_roc(start), "End_time": date_to_roc(stop),
                                  "MarketCode": mc, "CropCode": code}
                        if page > 1:
                            params["Page"] = str(page)
                        retrieved_at = now_iso()
                        r = get_with_retry(params, key)
                        if r.status_code != 200:
                            run.warn(f"HTTP {r.status_code} {params}")
                            break
                        # 先存原始檔，再解析（存檔失敗就不進下游）
                        save_bronze(run_id=run.run_id, source_key="DS01",
                                    file_name=f"{code}_{mc}_{start.year - 1911}_p{page}.json",
                                    content=r.content, url=r.url, retrieved_at=retrieved_at,
                                    parser_version=PARSER_VERSION, secret=key)
                        body = json.loads(r.content.decode("utf-8-sig"))
                        data = body.get("Data") or []
                        run.rows_in += len(data)
                        if body.get("RS") != "OK":
                            run.warn(f"RS={body.get('RS')} MSG={body.get('MSG')} {params}")
                            break
                        if not body.get("Next"):
                            break
                        page += 1
                        time.sleep(SLEEP_S)
                    time.sleep(SLEEP_S)
            print(f"  {code} 完成，目前累計 {run.rows_in} 筆")
        run.rows_out = run.rows_in
    print("下一步：python -m pkg_a_market.transform_market --run-id", run.run_id)


if __name__ == "__main__":
    main()
