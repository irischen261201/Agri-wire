r"""C 組：DS05 歷史颱風 ETL（存 Bronze ＋ 清洗產出 typhoon_events.csv）。

輸入：etl\data\inbox\ds05\*.csv（依 spec\config\typhoon_events_manual_template.csv 抄錄）
輸出：
  - etl\data\bronze\DS05\<YYYYmmddTHHMMSS>\<原檔名>（原封不動複製，已存在同檔名同雜湊者跳過）
  - etl\data\silver\typhoon_events.csv（21 欄，UTF-8 with BOM）

執行（在 repo 根目錄）：python etl\group_c\etl_ds05.py
"""
from __future__ import annotations

import csv
import datetime as dt
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (  # noqa: E402
    BRONZE_DIR,
    DATA_DIR,
    SILVER_DIR,
    TAIPEI_TZ,
    copy_inbox_to_bronze,
    now_iso,
    write_csv_rows,
)

SOURCE_KEY = "DS05"
INBOX_SUBDIR = "ds05"
MVP_END_DATE = dt.date(2026, 11, 30)

TEMPLATE_FIELDS = [
    "typhoon_id",
    "name_zh",
    "name_en",
    "path_class",
    "sea_warning_issued_at",
    "land_warning_issued_at",
    "land_warning_lifted_at",
    "sea_warning_lifted_at",
    "report_count",
    "detail_url",
    "transcribed_by",
    "transcribed_at",
    "review_status",
    "reviewed_by",
    "reviewed_at",
    "note",
]

OUTPUT_FIELDS = [
    "typhoon_id",
    "name_zh",
    "name_en",
    "path_class",
    "event_type",
    "sea_warning_issued_at",
    "land_warning_issued_at",
    "land_warning_lifted_at",
    "sea_warning_lifted_at",
    "d0_date",
    "in_event_analysis",
    "analysis_note",
    "report_count",
    "detail_url",
    "transcribed_by",
    "transcribed_at",
    "review_status",
    "reviewed_by",
    "reviewed_at",
    "note",
    "ingested_at",
]

SEA_ONLY_NOTE = "只發布海上警報，未發布陸上警報，不納入颱風事件分析"
VALID_PATH_CLASSES = {str(i) for i in range(1, 10)} | {"---"}
VALID_REVIEW_STATUSES = {"PENDING_REVIEW", "APPROVED", "REJECTED"}
TYPHOON_ID_RE = re.compile(r"^(\d{4})(\d{2})$")


def _parse_time(raw: str) -> dt.datetime | None:
    s = raw.strip()
    if not s:
        return None
    try:
        return dt.datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=TAIPEI_TZ)
    except ValueError:
        return None


def main() -> int:
    copied = copy_inbox_to_bronze(SOURCE_KEY, INBOX_SUBDIR, "*.csv")
    if copied:
        print(f"[DS05 Bronze] 新複製 {len(copied)} 個檔案至 bronze/DS05/：")
        for p in copied:
            print(f"  - {p.relative_to(DATA_DIR)}")
    else:
        print("[DS05 Bronze] inbox 無新增檔案（或皆已存在於 bronze）。")

    bronze_root = BRONZE_DIR / SOURCE_KEY
    # 依 <抓取時間> 資料夾名由舊到新排序，同一 typhoon_id 新的覆蓋舊的
    csv_files = sorted(bronze_root.glob("*/*.csv")) if bronze_root.exists() else []
    if not csv_files:
        print("[DS05 Transform] 警告：bronze/DS05/ 沒有任何抄錄 CSV 檔，尚未產出 silver。")
        return 1

    ingested_at = now_iso()
    events_by_id: dict[str, dict[str, Any]] = {}
    excluded_reasons: Counter[str] = Counter()
    excluded_details: list[str] = []
    skipped_after_cutoff = 0
    file_warnings: list[str] = []

    for csv_path in csv_files:
        rel = csv_path.relative_to(DATA_DIR)
        with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            fieldnames = reader.fieldnames or []
            missing_cols = [c for c in TEMPLATE_FIELDS if c not in fieldnames]
            if missing_cols:
                file_warnings.append(f"{rel}: 缺少範本欄位 {missing_cols}，整檔略過")
                continue

            for line_no, row in enumerate(reader, start=2):
                if all(not (v or "").strip() for v in row.values()):
                    continue

                reasons: list[str] = []
                tid = (row.get("typhoon_id") or "").strip()
                m_tid = TYPHOON_ID_RE.match(tid)
                if not m_tid or int(m_tid.group(1)) < 2024:
                    reasons.append("DQ-01 invalid_typhoon_id")

                sea_issued_raw = (row.get("sea_warning_issued_at") or "").strip()
                sea_lifted_raw = (row.get("sea_warning_lifted_at") or "").strip()
                land_issued_raw = (row.get("land_warning_issued_at") or "").strip()
                land_lifted_raw = (row.get("land_warning_lifted_at") or "").strip()

                if not sea_issued_raw or not sea_lifted_raw:
                    reasons.append("DQ-15 missing_sea_warning_time")

                if bool(land_issued_raw) != bool(land_lifted_raw):
                    reasons.append("DQ-15 land_warning_pair_incomplete")

                sea_issued = _parse_time(sea_issued_raw)
                sea_lifted = _parse_time(sea_lifted_raw)
                land_issued = _parse_time(land_issued_raw)
                land_lifted = _parse_time(land_lifted_raw)

                bad_time_fmt = (
                    (sea_issued_raw and sea_issued is None)
                    or (sea_lifted_raw and sea_lifted is None)
                    or (land_issued_raw and land_issued is None)
                    or (land_lifted_raw and land_lifted is None)
                )
                if bad_time_fmt:
                    reasons.append("DQ-01 invalid_time_format")

                # 海上警報發布日晚於 2026-11-30 → 略過（不算排除）
                if sea_issued is not None and sea_issued.date() > MVP_END_DATE:
                    skipped_after_cutoff += 1
                    continue

                present_times = [t for t in (sea_issued, land_issued, land_lifted, sea_lifted) if t is not None]
                if len(present_times) >= 2 and present_times != sorted(present_times):
                    reasons.append("DQ-01 time_order")

                rc_raw = (row.get("report_count") or "").strip()
                try:
                    rc = int(rc_raw)
                    if rc <= 0:
                        reasons.append("DQ-15 invalid_report_count")
                except ValueError:
                    rc = 0
                    reasons.append("DQ-15 invalid_report_count")

                path_raw = (row.get("path_class") or "").strip()
                if path_raw not in VALID_PATH_CLASSES:
                    reasons.append("DQ-15 invalid_path_class")

                review_status = (row.get("review_status") or "").strip() or "PENDING_REVIEW"
                reviewed_by = (row.get("reviewed_by") or "").strip()
                if review_status not in VALID_REVIEW_STATUSES:
                    reasons.append("DQ-15 invalid_review_status")
                elif review_status == "APPROVED" and not reviewed_by:
                    reasons.append("DQ-15 approved_without_reviewer")

                if reasons:
                    joined = "; ".join(reasons)
                    for r_code in reasons:
                        excluded_reasons[r_code] += 1
                    excluded_details.append(f"{tid or f'第{line_no}列'} ({rel}): {joined}")
                    continue

                has_land = land_issued is not None
                out_row = {
                    "typhoon_id": tid,
                    "name_zh": (row.get("name_zh") or "").strip(),
                    "name_en": (row.get("name_en") or "").strip(),
                    "path_class": "" if path_raw == "---" else path_raw,
                    "event_type": "SEA_AND_LAND" if has_land else "SEA_ONLY",
                    "sea_warning_issued_at": sea_issued.isoformat(),
                    "land_warning_issued_at": land_issued.isoformat() if land_issued else "",
                    "land_warning_lifted_at": land_lifted.isoformat() if land_lifted else "",
                    "sea_warning_lifted_at": sea_lifted.isoformat(),
                    "d0_date": land_issued.date().isoformat() if land_issued else "",
                    "in_event_analysis": "true" if has_land else "false",
                    "analysis_note": "" if has_land else SEA_ONLY_NOTE,
                    "report_count": rc,
                    "detail_url": (row.get("detail_url") or "").strip(),
                    "transcribed_by": (row.get("transcribed_by") or "").strip(),
                    "transcribed_at": (row.get("transcribed_at") or "").strip(),
                    "review_status": review_status,
                    "reviewed_by": reviewed_by,
                    "reviewed_at": (row.get("reviewed_at") or "").strip(),
                    "note": (row.get("note") or "").strip(),
                    "ingested_at": ingested_at,
                }
                events_by_id[tid] = out_row

    out_rows = [events_by_id[k] for k in sorted(events_by_id)]
    out_path = SILVER_DIR / "typhoon_events.csv"
    written = write_csv_rows(out_path, OUTPUT_FIELDS, out_rows)

    years = Counter(r["typhoon_id"][:4] for r in out_rows)
    pending = [f"{r['typhoon_id']} {r['name_zh']}" for r in out_rows if r["review_status"] != "APPROVED"]

    print(f"\n[DS05 Transform] 完成：讀取 {len(csv_files)} 檔，輸出 {written} 筆至 {out_path.relative_to(DATA_DIR)}")
    print(f"  各年颱風數：{dict(sorted(years.items()))}（預期 2024: 4, 2025: 5, 2026: 5）")
    print(f"  待核准（非 APPROVED）：{len(pending)} 筆")
    if pending:
        print(f"    - {', '.join(pending)}")
    if skipped_after_cutoff:
        print(f"  略過（晚於 2026-11-30）：{skipped_after_cutoff} 筆")
    print(f"  排除筆數：{len(excluded_details)} 筆")
    for detail in excluded_details:
        print(f"    - {detail}")
    for w in file_warnings:
        print(f"  WARN: {w}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
