"""B 組 步驟 B3：Transform＋Validate 供苗 → silver/seedling_reports.csv。

轉換規則：
  - 旬別轉日期：上旬 1–10 日、中旬 11–20 日、下旬 21 日–月底
  - 預定採收「2上旬」：月份比公告月份小就是隔年（例：113 年 12 月公告、採收 2 上旬 → 2025-02-01～02-10）
  - estimate_value 單位是「千株」（data.gov.tw 欄位說明），×1000 存成株
  - 近 3 年平均 = 0 表示沒有比較基準 → 存空值，增減百分比也存空值（DQ-15 不把缺值當 0）
  - 官方增減百分比與自算值差 >1 個百分點：整列保留，dq_flag 標 DQ-07，不改官方值
  - 只留公告旬 period_start ≥ 2024-01-01
注意：供苗是「出苗量」，不是產量（SRS 限制）。

執行：python -m pkg_b_seedling_master.transform_seedling [--run-id ...]
"""
from __future__ import annotations

import argparse
import calendar
import csv
import datetime as dt
import json
import re
from decimal import Decimal

from common.bronze import (DATA_DIR, MVP_START, QUARANTINE_DIR, SILVER_DIR, EtlRun,
                           documents_of_run, load_code_map, now_iso)

PARSER_VERSION = "ds02-transform-1.0"
SEASON = {"上旬": (1, 10), "中旬": (11, 20), "下旬": (21, None)}
LIGHTS = {"green", "yellow", "red", "purple"}
SILVER_FIELDS = [
    "product_id", "unit_id", "roc_year", "report_month", "season", "period_start", "period_end",
    "harvest_text", "harvest_start", "harvest_end", "seedling_count", "seedling_count_k_raw",
    "avg_3yr_count", "comparison_pct", "comparison_pct_calc", "warning_level", "dq_flag", "revision_no",
    "source_document_id", "parser_version", "ingested_at",
]


def ten_day(year: int, month: int, season: str) -> tuple[dt.date, dt.date]:
    a, b = SEASON[season]
    b = b or calendar.monthrange(year, month)[1]
    return dt.date(year, month, a), dt.date(year, month, b)


def parse(x: dict, product_id: str, unit_id: str):
    try:
        roc_year, month = int(x["year"]), int(x["month"])
        season = x["season"].strip()
        if season not in SEASON or not 1 <= month <= 12:
            return None, "DQ-01 invalid_season_or_month"
        year = roc_year + 1911
        p_start, p_end = ten_day(year, month, season)
    except (KeyError, ValueError, TypeError):
        return None, "DQ-01 invalid_date"
    if p_start < MVP_START:
        return None, "SKIP before_2024"
    hm = re.fullmatch(r"(\d{1,2})(上旬|中旬|下旬)", str(x.get("harvesting", "")).strip())
    if not hm or not 1 <= int(hm.group(1)) <= 12:
        return None, "DQ-01 invalid_harvesting"
    h_month = int(hm.group(1))
    h_year = year + 1 if h_month < month else year
    h_start, h_end = ten_day(h_year, h_month, hm.group(2))
    try:
        est_k = Decimal(str(x["estimate_value"]).replace(",", ""))
        avg_k = Decimal(str(x.get("ave_value_yoy_in_3yrs", "")).replace(",", "") or "0")
    except Exception:
        return None, "DQ-15 non_numeric_value"
    if est_k < 0 or avg_k < 0:
        return None, "DQ-05 negative_value"
    light = str(x.get("warning_light", "")).strip().lower()
    if light not in LIGHTS:
        return None, "DQ-15 unknown_warning_light"
    pct, pct_calc, flag = None, None, ""
    if avg_k > 0:
        # 官方多數寫成「+10%」，偶爾只寫「0」（沒有 % 號），兩種都接受
        pm = re.fullmatch(r"([+-]?\d+(?:\.\d+)?)%?", str(x.get("persent_yoy_in_3yrs", "")).strip())
        if not pm:
            return None, "DQ-15 invalid_percent"
        pct = Decimal(pm.group(1))
        # 用出苗量自己算一次。官方百分比偶有錯（實測 113–115 年有 7 筆，含正負號相反），
        # 依 SRS「異常值保留原始證據、人工核對而非任意修正」：整列保留，
        # comparison_pct 存官方原值，另存自算值並標 dq_flag。
        # 使用者決定（2026-12-15）：儀表板用官方值，但 dq_flag 有值時要標示「官方資訊有誤」。
        pct_calc = ((est_k - avg_k) / avg_k * 100).quantize(Decimal("0.01"))
        if abs(pct_calc - pct) > Decimal("1"):
            flag = "DQ-07 percent_mismatch"
    return {
        "product_id": product_id, "unit_id": unit_id,
        "roc_year": roc_year, "report_month": month, "season": season,
        "period_start": p_start.isoformat(), "period_end": p_end.isoformat(),
        "harvest_text": hm.group(0),
        "harvest_start": h_start.isoformat(), "harvest_end": h_end.isoformat(),
        "seedling_count": int(est_k * 1000),
        "seedling_count_k_raw": est_k,
        "avg_3yr_count": int(avg_k * 1000) if avg_k > 0 else "",
        "comparison_pct": pct if pct is not None else "",
        "comparison_pct_calc": pct_calc if pct_calc is not None else "",
        "warning_level": light,
        "dq_flag": flag,
    }, None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id")
    args = ap.parse_args()
    run_id, docs = documents_of_run("DS02", args.run_id)
    code_map = load_code_map("MOA_SEEDLING")
    ingested_at = now_iso()

    with EtlRun("DS02", "transform", run_id=run_id) as run:
        good, quarantine, skipped = {}, [], 0
        for doc in docs:
            unit_id = doc["file_path"].rsplit("_", 1)[-1].removesuffix(".json")
            m = code_map[unit_id][0]
            for x in json.loads((DATA_DIR / doc["file_path"]).read_text(encoding="utf-8-sig")):
                run.rows_in += 1
                row, why = parse(x, m["product_id"], unit_id)
                if why == "SKIP before_2024":
                    skipped += 1
                    continue
                if row is None:
                    quarantine.append({"reason": why, "source_document_id": doc["source_document_id"],
                                       "raw_json": json.dumps(x, ensure_ascii=False)})
                    continue
                k = (row["product_id"], row["roc_year"], row["report_month"], row["season"])
                if k in good:
                    quarantine.append({"reason": "DQ-08 duplicate_key", "source_document_id": doc["source_document_id"],
                                       "raw_json": json.dumps(x, ensure_ascii=False)})
                    continue
                row.update(revision_no=1, source_document_id=doc["source_document_id"],
                           parser_version=PARSER_VERSION, ingested_at=ingested_at)
                good[k] = row
        rows = sorted(good.values(), key=lambda r: (r["product_id"], r["period_start"]))
        with (SILVER_DIR / "seedling_reports.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS)
            w.writeheader()
            w.writerows(rows)
        with (QUARANTINE_DIR / "seedling_reports_quarantine.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["reason", "source_document_id", "raw_json"])
            w.writeheader()
            w.writerows(quarantine)
        run.rows_out, run.rows_quarantine = len(rows), len(quarantine)
        print(f"  113 年以前略過 {skipped} 筆")
        for r in rows:
            if r["dq_flag"]:
                run.warn(f"{r['dq_flag']} {r['product_id']} {r['roc_year']}/{r['report_month']} {r['season']}："
                         f"官方 {r['comparison_pct']}%，自算 {r['comparison_pct_calc']}%（已保留，請人工核對）")
        for q in quarantine:
            run.warn(f"{q['reason']}: {q['raw_json'][:120]}")


if __name__ == "__main__":
    main()
