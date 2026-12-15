"""A 組 步驟 A2：Transform＋Validate 行情 → silver/market_prices.csv。

讀取 A1 那次 Extract 的原始 JSON（從 meta/source_documents_DS01.csv 找），逐筆：
  民國→西元、白名單＋有效期間對代碼、DQ 檢查、去重。
沒通過的放 quarantine/market_prices_quarantine.csv，附原因，不修改、不補零。

執行：python -m pkg_a_market.transform_market               （取最新一次 Extract）
      python -m pkg_a_market.transform_market --run-id 2026...  （指定某次）
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
from decimal import Decimal, InvalidOperation

from common.bronze import (DATA_DIR, MVP_START, QUARANTINE_DIR, SILVER_DIR, TZ_TAIPEI, EtlRun,
                           documents_of_run, load_code_map, now_iso, read_csv, resolve_code,
                           roc_to_date)

PARSER_VERSION = "ds01-transform-1.0"

SILVER_FIELDS = [
    "trade_date", "roc_date", "market_code", "market_name", "product_id", "crop_code",
    "crop_name", "tc_type", "origin", "series_role", "in_domestic_total", "is_benchmark",
    "upper_price", "middle_price", "lower_price", "avg_price", "volume_kg",
    "revision_no", "source_document_id", "parser_version", "ingested_at",
]
QUAR_FIELDS = ["reason", "source_document_id", "raw_json"]


def dec(v) -> Decimal | None:
    if v is None or v == "":
        return None
    try:
        return Decimal(str(v))
    except InvalidOperation:
        return None


def check_row(x: dict, code_map, markets: dict[str, str], today: dt.date):
    """回傳 (清洗後的 dict, None) 或 (None, 失敗原因)。"""
    code = (x.get("CropCode") or "").strip()
    if code in ("", "-"):
        return None, "DQ-09 market_closed_or_blank_code"      # 休市列：不補零，也不進 Silver
    try:
        d = roc_to_date(x["TransDate"])
    except (KeyError, ValueError):
        return None, "DQ-01 invalid_date"
    if d < MVP_START or d > today:
        return None, "DQ-01 date_out_of_range"
    mc = str(x.get("MarketCode", "")).strip()
    if mc not in markets:
        return None, "DQ-03 market_not_in_scope"
    m, why = resolve_code(code_map, code, d)
    if m is None:
        return None, f"DQ-02 {why}"
    up, mid, low, avg, qty = (dec(x.get(k)) for k in
                              ("Upper_Price", "Middle_Price", "Lower_Price", "Avg_Price", "Trans_Quantity"))
    if None in (up, mid, low, avg, qty):
        return None, "DQ-15 missing_value"
    if min(up, mid, low, avg) < 0:
        return None, "DQ-04 negative_price"
    if qty < 0:
        return None, "DQ-05 negative_volume"
    if not (up >= mid >= low):
        return None, "DQ-06 upper_middle_lower_order"
    if not (low <= avg <= up):
        return None, "DQ-07 avg_outside_low_up"
    return {
        "trade_date": d.isoformat(),
        "roc_date": x["TransDate"],
        "market_code": mc,
        "market_name": markets[mc],          # 統一成「臺北一／臺北二」
        "product_id": m["product_id"],
        "crop_code": code,
        "crop_name": (x.get("CropName") or "").strip(),
        "tc_type": x.get("TcType", ""),
        "origin": m["origin"],
        "series_role": m["series_role"],
        "in_domestic_total": m["in_domestic_total"],
        "is_benchmark": m["is_benchmark"],
        "upper_price": up, "middle_price": mid, "lower_price": low, "avg_price": avg,
        "volume_kg": qty,
    }, None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", help="Extract 的 run_id（預設最新一次）")
    args = ap.parse_args()

    run_id, docs = documents_of_run("DS01", args.run_id)
    code_map = load_code_map("MOA_MARKET")
    markets = {m["market_code"]: m["market_name"] for m in read_csv(SILVER_DIR / "markets.csv")}
    today = dt.datetime.now(TZ_TAIPEI).date()
    ingested_at = now_iso()

    with EtlRun("DS01", "transform", run_id=run_id) as run:
        good: dict[tuple, dict] = {}
        conflict_keys: set[tuple] = set()
        quarantine: list[dict] = []
        for doc in docs:
            body = json.loads((DATA_DIR / doc["file_path"]).read_text(encoding="utf-8-sig"))
            for x in body.get("Data") or []:
                run.rows_in += 1
                row, why = check_row(x, code_map, markets, today)
                if row is None:
                    quarantine.append({"reason": why, "source_document_id": doc["source_document_id"],
                                       "raw_json": json.dumps(x, ensure_ascii=False)})
                    continue
                row.update(revision_no=1, source_document_id=doc["source_document_id"],
                           parser_version=PARSER_VERSION, ingested_at=ingested_at)
                k = (row["trade_date"], row["market_code"], row["crop_code"])   # DQ-08 唯一鍵
                if k in good:
                    same = all(good[k][f] == row[f] for f in
                               ("upper_price", "middle_price", "lower_price", "avg_price", "volume_kg"))
                    if not same:
                        conflict_keys.add(k)
                    # 完全相同的重複（翻頁切在同一天時可能發生）只留一筆
                    continue
                good[k] = row

        for k in conflict_keys:      # 同鍵不同值：兩邊都不進 Silver，交給人工核對
            r = good.pop(k)
            quarantine.append({"reason": "DQ-08 duplicate_key_different_values",
                               "source_document_id": r["source_document_id"],
                               "raw_json": json.dumps({f: str(r[f]) for f in SILVER_FIELDS}, ensure_ascii=False)})

        rows = sorted(good.values(), key=lambda r: (r["trade_date"], r["market_code"], r["crop_code"]))
        with (SILVER_DIR / "market_prices.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS)
            w.writeheader()
            w.writerows(rows)
        with (QUARANTINE_DIR / "market_prices_quarantine.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=QUAR_FIELDS)
            w.writeheader()
            w.writerows(quarantine)
        run.rows_out, run.rows_quarantine = len(rows), len(quarantine)

        # 給人看的摘要：每個代碼每年幾筆，方便跟官方網頁抽查
        summary: dict[tuple, int] = {}
        for r in rows:
            kk = (r["product_id"], r["crop_code"], r["trade_date"][:4])
            summary[kk] = summary.get(kk, 0) + 1
        for kk in sorted(summary):
            print("  ", *kk, summary[kk])
        reasons: dict[str, int] = {}
        for q in quarantine:
            reasons[q["reason"]] = reasons.get(q["reason"], 0) + 1
        for why, n in sorted(reasons.items()):
            run.warn(f"quarantine {why}: {n} 筆")   # 有 quarantine 時狀態會是 PARTIAL，請人工看原因


if __name__ == "__main__":
    main()
