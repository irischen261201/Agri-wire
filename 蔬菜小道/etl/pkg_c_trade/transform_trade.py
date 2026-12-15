"""C 組 步驟 C3：Transform＋Validate 貿易 → silver/monthly_imports.csv、silver/countries.csv。

GA30 CSV 的特性（2026-12-15 用 113 年 1 月樣本確認）：
  - 編碼 Big5（用 cp950 讀），第一列是標題：
    進出口別,日期,貨品號列,中文貨名,英文貨名,國家,美元(千元),新臺幣(千元),重量(公斤)
  - 日期是「113年1月」；金額單位「千元」，重量已經是公斤
  - 中文貨名有缺字（「韮」變成「?」），所以貨名一律用對照表的，不用檔案裡的
  - 號列 11 碼（含檢查碼），要當字串處理，不可轉成數字（開頭的 0 會不見）

執行：python -m pkg_c_trade.transform_trade [--end-month 2026-11]
      （會清洗 source_documents_GA30.csv 登記過的「全部」檔案，因為人工下載常分好幾次）
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import re
from decimal import Decimal, InvalidOperation

from common.bronze import (DATA_DIR, MVP_START, QUARANTINE_DIR, SILVER_DIR, EtlRun,
                           documents_of_run, load_code_map, now_iso, resolve_code)

PARSER_VERSION = "ga30-transform-1.0"
EXPECTED_HEADER = ["進出口別", "日期", "貨品號列", "中文貨名", "英文貨名", "國家",
                   "美元(千元)", "新臺幣(千元)", "重量(公斤)"]
FLOW_IMPORT = "進口總值(含復進口)"
TOTAL_WORDS = {"合計", "總計", "全部國家", "總值"}
SILVER_FIELDS = [
    "trade_month", "roc_month", "flow", "commodity_code", "product_id", "commodity_name_zh",
    "country_name_zh", "net_weight_kg", "value_usd", "value_twd",
    "value_usd_k_raw", "value_twd_k_raw", "revision_status", "revision_no",
    "source_document_id", "parser_version", "ingested_at",
]


def num(s: str) -> Decimal | None:
    s = (s or "").strip().replace(",", "")
    if s in ("", "-"):
        return None
    try:
        return Decimal(s)
    except InvalidOperation:
        return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--end-month", default="2026-11", help="MVP 約定到 115/11（2026-11）")
    args = ap.parse_args()
    end_month = dt.date.fromisoformat(args.end_month + "-01")

    run_id, docs = documents_of_run("GA30", all_runs=True)
    code_map = load_code_map("CCC")
    ingested_at = now_iso()

    with EtlRun("GA30", "transform", run_id=run_id) as run:
        good, conflicts, quarantine = {}, set(), []

        def q(reason, doc, raw):
            quarantine.append({"reason": reason, "source_document_id": doc["source_document_id"],
                               "raw_json": json.dumps(raw, ensure_ascii=False)})

        for doc in docs:
            text = (DATA_DIR / doc["file_path"]).read_bytes().decode("cp950", errors="replace")
            reader = csv.reader(io.StringIO(text))
            header = [h.strip() for h in next(reader)]
            if header != EXPECTED_HEADER:           # 步驟 04 Schema 檢查：欄位變了就整檔停下
                raise SystemExit(f"{doc['file_path']} 欄位跟預期不同，請人工確認：{header}")
            for cells in reader:
                if not any(c.strip() for c in cells):
                    continue
                run.rows_in += 1
                raw = dict(zip(EXPECTED_HEADER, cells))
                if len(cells) != len(EXPECTED_HEADER):
                    q("SCHEMA column_count", doc, cells); continue
                flow, roc_m, code, _, _, country, usd_k, twd_k, kg = (c.strip() for c in cells)
                if flow != FLOW_IMPORT:
                    q("SCHEMA not_import_flow", doc, raw); continue
                if not code or country in TOTAL_WORDS or not country:
                    q("DQ-11 total_or_blank_row", doc, raw); continue
                mm = re.fullmatch(r"(\d{2,3})年(\d{1,2})月", roc_m)
                if not mm or not 1 <= int(mm.group(2)) <= 12:
                    q("DQ-01 invalid_month", doc, raw); continue
                month = dt.date(int(mm.group(1)) + 1911, int(mm.group(2)), 1)
                if month < MVP_START or month > end_month:
                    q("DQ-01 month_out_of_range", doc, raw); continue
                m, why = resolve_code(code_map, code, month)
                if m is None:
                    q(f"DQ-02 {why}", doc, raw); continue
                usd, twd, w = num(usd_k), num(twd_k), num(kg)
                if None in (usd, twd, w):
                    q("DQ-15 missing_value", doc, raw); continue
                if min(usd, twd, w) < 0:
                    q("DQ-05 negative_value", doc, raw); continue
                row = {
                    "trade_month": month.isoformat(), "roc_month": roc_m, "flow": "IMPORT",
                    "commodity_code": code, "product_id": m["product_id"],
                    "commodity_name_zh": m["code_name"], "country_name_zh": country,
                    "net_weight_kg": w,
                    "value_usd": usd * 1000, "value_twd": twd * 1000,     # DQ-10 千元 → 元
                    "value_usd_k_raw": usd, "value_twd_k_raw": twd,
                    "revision_status": "",        # GA30 匯出檔沒有初步／正式欄位，不自行填（DQ-12）
                    "revision_no": 1,
                    "source_document_id": doc["source_document_id"],
                    "parser_version": PARSER_VERSION, "ingested_at": ingested_at,
                }
                k = (row["trade_month"], code, country)          # DQ-08 月×號列×國別
                if k in good:
                    if any(good[k][f] != row[f] for f in ("net_weight_kg", "value_usd_k_raw", "value_twd_k_raw")):
                        conflicts.add(k)
                    continue
                good[k] = row

        for k in conflicts:
            r = good.pop(k)
            quarantine.append({"reason": "DQ-08 duplicate_key_different_values（可能是官方修訂，請人工判斷）",
                               "source_document_id": r["source_document_id"],
                               "raw_json": json.dumps({f: str(r[f]) for f in SILVER_FIELDS}, ensure_ascii=False)})

        rows = sorted(good.values(), key=lambda r: (r["trade_month"], r["commodity_code"], r["country_name_zh"]))
        with (SILVER_DIR / "monthly_imports.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS)
            w.writeheader()
            w.writerows(rows)
        with (QUARANTINE_DIR / "monthly_imports_quarantine.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["reason", "source_document_id", "raw_json"])
            w.writeheader()
            w.writerows(quarantine)
        countries = sorted({r["country_name_zh"] for r in rows})
        with (SILVER_DIR / "countries.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(["country_name_zh"])
            w.writerows([c] for c in countries)
        run.rows_out, run.rows_quarantine = len(rows), len(quarantine)

        # 完整性檢查：每個號列應該有 113/1 到 end_month 的每個月（沒進口的月份官方不會有列，屬正常，列出給人看）
        months, mth = [], MVP_START
        while mth <= end_month:
            months.append(mth.isoformat())
            mth = dt.date(mth.year + mth.month // 12, mth.month % 12 + 1, 1)
        for code, rows_m in sorted(code_map.items()):
            if rows_m[0]["series_role"] == "excluded":
                continue
            have = {r["trade_month"] for r in rows if r["commodity_code"] == code}
            missing = [x[:7] for x in months if x not in have]
            # 沒有進口的月份官方不會出現該列，屬正常；但如果整年都沒有，多半是漏下載
            print(f"  {code} {rows_m[0]['code_name'][:12]}：{len(have)}/{len(months)} 個月有資料"
                  + (f"，缺 {', '.join(missing)}" if 0 < len(missing) <= 12 else ""))
        reasons = {}
        for x in quarantine:
            reasons[x["reason"]] = reasons.get(x["reason"], 0) + 1
        for why, n in sorted(reasons.items()):
            run.warn(f"quarantine {why}: {n} 筆")


if __name__ == "__main__":
    main()
