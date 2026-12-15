"""C 組 步驟 C6：清洗 DS05 人工抄錄的颱風警報事件 → data/silver/typhoon_events.csv

規則
  - typhoon_id：6 位數 YYYYNN（例如 202418），年份 >= 2024
  - 時間格式 YYYY-MM-DD HH:MM（臺北時間，照頁面抄）
  - 時間順序：海上警報發布 <= 陸上警報發布 <= 陸上警報解除 <= 海上警報解除
    陸上兩欄要嘛都填、要嘛都空（只有海上警報）
  - d0_date＝陸上警報發布日（SRS 定義）。
  - 只有海上警報的颱風：保留在表裡，但不納入颱風事件分析（使用者 12-15 決定）：
    event_type=SEA_ONLY、d0_date 為 NULL、in_event_analysis=false，analysis_note 自動加備註
  - path_class：1–9；頁面顯示「---」就照抄，清洗後存 NULL
  - review_status：PENDING_REVIEW（預設）/ APPROVED / REJECTED；APPROVED 必須填 reviewed_by
    儀表板與預警只能用 APPROVED 的事件（SRS：颱風事件要人工核准）
  - 登記過多個檔時，同一 typhoon_id 以最後登記的檔為準
  - 檢查不過的列放 quarantine/typhoon_events_quarantine.csv

執行：python -m pkg_c_trade.transform_typhoon
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import re

from common.bronze import (DATA_DIR, QUARANTINE_DIR, SILVER_DIR, TZ_TAIPEI, EtlRun,
                           documents_of_run, now_iso)

PARSER_VERSION = "ds05-manual-1.0"
REQUIRED = ["typhoon_id", "name_zh", "name_en", "path_class", "sea_warning_issued_at",
            "land_warning_issued_at", "land_warning_lifted_at", "sea_warning_lifted_at",
            "report_count", "detail_url", "transcribed_by", "transcribed_at",
            "review_status", "reviewed_by", "reviewed_at", "note"]
SILVER_FIELDS = ["typhoon_id", "name_zh", "name_en", "path_class", "event_type",
                 "sea_warning_issued_at", "land_warning_issued_at", "land_warning_lifted_at",
                 "sea_warning_lifted_at", "d0_date", "in_event_analysis", "analysis_note", "report_count", "detail_url",
                 "transcribed_by", "transcribed_at", "review_status", "reviewed_by", "reviewed_at",
                 "note", "source_document_id", "parser_version", "ingested_at"]
STATUSES = {"PENDING_REVIEW", "APPROVED", "REJECTED"}


def ts(s: str) -> dt.datetime | None:
    s = s.strip()
    if not s:
        return None
    return dt.datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=TZ_TAIPEI)


def main() -> None:
    _, docs = documents_of_run("DS05", all_runs=True)
    latest: dict[str, dict] = {}
    bad = []
    with EtlRun("DS05", "transform") as run:
        for d in sorted(docs, key=lambda x: x["retrieved_at"]):   # 舊→新，新的覆蓋舊的
            text = (DATA_DIR / d["file_path"]).read_bytes().decode("utf-8-sig")
            reader = csv.DictReader(io.StringIO(text))
            lack = [c for c in REQUIRED if c not in (reader.fieldnames or [])]
            if lack:
                run.warn(f"{d['file_path']} 缺欄位 {lack}，整檔略過（請用 config 的範本）")
                continue
            for r in reader:
                if not any(v.strip() for v in r.values() if v):
                    continue
                run.rows_in += 1
                r = {k: (v or "").strip() for k, v in r.items() if k}
                r.update(source_document_id=d["source_document_id"])
                reasons = []
                if not re.fullmatch(r"20(2[4-9]|[3-9]\d)\d{2}", r["typhoon_id"]):
                    reasons.append("typhoon_id 需為 YYYYNN 且 >= 2024")
                try:
                    t = {k: ts(r[k]) for k in ("sea_warning_issued_at", "land_warning_issued_at",
                                              "land_warning_lifted_at", "sea_warning_lifted_at")}
                except ValueError:
                    reasons.append("時間格式需為 YYYY-MM-DD HH:MM")
                    t = {}
                if t:
                    if not t["sea_warning_issued_at"] or not t["sea_warning_lifted_at"]:
                        reasons.append("海上警報發布、解除時間必填")
                    if bool(t["land_warning_issued_at"]) != bool(t["land_warning_lifted_at"]):
                        reasons.append("陸上警報發布、解除要同時填或同時空")
                    seq = [v for v in (t["sea_warning_issued_at"], t["land_warning_issued_at"],
                                       t["land_warning_lifted_at"], t["sea_warning_lifted_at"]) if v]
                    if seq != sorted(seq):
                        reasons.append("時間順序錯誤")
                if not r["report_count"].isdigit() or int(r["report_count"]) <= 0:
                    reasons.append("report_count 需為正整數")
                if r["path_class"] not in {"---", ""} and r["path_class"] not in {str(i) for i in range(1, 10)}:
                    reasons.append("path_class 需為 1–9 或 ---")
                r["review_status"] = r["review_status"] or "PENDING_REVIEW"
                if r["review_status"] not in STATUSES:
                    reasons.append("review_status 不認得")
                if r["review_status"] == "APPROVED" and not r["reviewed_by"]:
                    reasons.append("APPROVED 必須填 reviewed_by")
                if reasons:
                    bad.append({**r, "reason": "; ".join(reasons)})
                    continue
                land = t["land_warning_issued_at"]
                r.update({k: (v.isoformat() if v else "") for k, v in t.items()})
                r["path_class"] = "" if r["path_class"] == "---" else r["path_class"]
                r["event_type"] = "SEA_AND_LAND" if land else "SEA_ONLY"
                r["d0_date"] = land.date().isoformat() if land else ""
                r["in_event_analysis"] = "true" if land else "false"
                r["analysis_note"] = "" if land else "只發布海上警報，未發布陸上警報，不納入颱風事件分析"
                latest[r["typhoon_id"]] = r

        ingested = now_iso()
        rows = []
        for r in sorted(latest.values(), key=lambda x: x["typhoon_id"]):
            r.update(parser_version=PARSER_VERSION, ingested_at=ingested)
            rows.append(r)
        with (SILVER_DIR / "typhoon_events.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS, extrasaction="ignore")
            w.writeheader()
            w.writerows(rows)
        with (QUARANTINE_DIR / "typhoon_events_quarantine.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=REQUIRED + ["source_document_id", "reason"], extrasaction="ignore")
            w.writeheader()
            w.writerows(bad)
        run.rows_out, run.rows_quarantine = len(rows), len(bad)
        if bad:
            run.warn(f"{len(bad)} 列沒通過檢查，請看 typhoon_events_quarantine.csv 修正後重新登記")
        pending = [r["typhoon_id"] for r in rows if r["review_status"] == "PENDING_REVIEW"]
        if pending:
            print(f"  尚待核准 {len(pending)} 筆：{', '.join(pending)}（核准前儀表板不會用）")
        by_year: dict[str, int] = {}
        for r in rows:
            by_year[r["typhoon_id"][:4]] = by_year.get(r["typhoon_id"][:4], 0) + 1
        print("  各年颱風數：", by_year, "（2026-12-15 對照：2024=4、2025=5、2026=5）")


if __name__ == "__main__":
    main()
