r"""C 組：GA30 貿易 ETL（存 Bronze ＋ 清洗產出 monthly_imports.csv、countries.csv）。

輸入：
  - 人工下載檔：etl\data\inbox\ga30\*.csv（Big5 / cp950，不可用 Excel 另存）
  - 白名單：etl\data\silver\product_code_maps.csv（若不存在則讀 spec\config\product_code_map_seed.csv）
輸出：
  - etl\data\bronze\GA30\<YYYYmmddTHHMMSS>\<原檔名>（原封不動複製，已存在同檔名同雜湊者跳過）
  - etl\data\silver\monthly_imports.csv（15 欄，UTF-8 with BOM）
  - etl\data\silver\countries.csv（1 欄，UTF-8 with BOM）

執行（在 repo 根目錄）：python etl\group_c\etl_ga30.py
"""
from __future__ import annotations

import csv
import datetime as dt
import re
import sys
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (  # noqa: E402
    BRONZE_DIR,
    DATA_DIR,
    SILVER_DIR,
    SPEC_CONFIG_DIR,
    copy_inbox_to_bronze,
    now_iso,
    read_csv_rows,
    write_csv_rows,
)

SOURCE_KEY = "GA30"
INBOX_SUBDIR = "ga30"

EXPECTED_HEADER = [
    "進出口別",
    "日期",
    "貨品號列",
    "中文貨名",
    "英文貨名",
    "國家",
    "美元(千元)",
    "新臺幣(千元)",
    "重量(公斤)",
]
EXPECTED_FLOW = "進口總值(含復進口)"
TOTAL_COUNTRY_LABELS = {"", "合計", "總計", "全部國家", "總值"}

MIN_MONTH = dt.date(2024, 1, 1)
MAX_MONTH = dt.date(2026, 11, 1)
TOTAL_MONTHS = 35  # 2024-01 ~ 2026-11

ROC_MONTH_RE = re.compile(r"^(\d+)年(\d{1,2})月(?:\([^)]*\))?$")

MONTHLY_IMPORTS_FIELDS = [
    "trade_month",
    "roc_month",
    "flow",
    "commodity_code",
    "product_id",
    "commodity_name_zh",
    "country_name_zh",
    "net_weight_kg",
    "value_usd",
    "value_twd",
    "value_usd_k_raw",
    "value_twd_k_raw",
    "revision_status",
    "revision_no",
    "ingested_at",
]


def _load_ccc_whitelist() -> dict[str, list[dict[str, Any]]]:
    silver_map = SILVER_DIR / "product_code_maps.csv"
    src = silver_map if silver_map.exists() else (SPEC_CONFIG_DIR / "product_code_map_seed.csv")
    rows = read_csv_rows(src)
    by_code: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        if r.get("code_system") != "CCC":
            continue
        vf = dt.date.fromisoformat(r["valid_from"]) if r.get("valid_from") else None
        vt = dt.date.fromisoformat(r["valid_to"]) if r.get("valid_to") else None
        by_code[r["external_code"]].append(
            {
                "product_id": r["product_id"],
                "code_name": r["code_name"],
                "series_role": r["series_role"],
                "mapping_status": r["mapping_status"],
                "valid_from": vf,
                "valid_to": vt,
            }
        )
    return by_code


def _lookup_ccc(
    whitelist: dict[str, list[dict[str, Any]]],
    code: str,
    trade_month: dt.date,
) -> tuple[dict[str, Any] | None, str | None]:
    entries = whitelist.get(code)
    if not entries:
        return None, "DQ-02 code_not_in_whitelist"

    in_period = [
        e
        for e in entries
        if (e["valid_from"] is None or e["valid_from"] <= trade_month)
        and (e["valid_to"] is None or trade_month <= e["valid_to"])
    ]
    if not in_period:
        return None, "DQ-02 outside_code_valid_period"

    entry = in_period[0]
    if entry["mapping_status"] != "approved":
        return None, "DQ-02 mapping_not_approved"
    if entry["series_role"] == "excluded":
        return None, "DQ-02 code_excluded"
    return entry, None


def _parse_roc_month(raw: str) -> dt.date | None:
    m = ROC_MONTH_RE.match(raw.strip())
    if not m:
        return None
    roc_year = int(m.group(1))
    month = int(m.group(2))
    if not (1 <= month <= 12):
        return None
    return dt.date(roc_year + 1911, month, 1)


def _parse_decimal(raw: str) -> Decimal | None:
    s = raw.replace(",", "").strip()
    if not s:
        return None
    try:
        return Decimal(s)
    except InvalidOperation:
        return None


def _fmt_decimal(d: Decimal) -> str:
    # 避免科學記號（如 1E+3），保留原始數值精度
    s = format(d, "f")
    return s


def main() -> int:
    copied = copy_inbox_to_bronze(SOURCE_KEY, INBOX_SUBDIR, "*.csv")
    if copied:
        print(f"[GA30 Bronze] 新複製 {len(copied)} 個檔案至 bronze/GA30/：")
        for p in copied:
            print(f"  - {p.relative_to(DATA_DIR)}")
    else:
        print("[GA30 Bronze] inbox 無新增檔案（或皆已存在於 bronze）。")

    bronze_root = BRONZE_DIR / SOURCE_KEY
    csv_files = sorted(bronze_root.glob("*/*.csv")) if bronze_root.exists() else []
    if not csv_files:
        print("[GA30 Transform] 警告：bronze/GA30/ 沒有任何 CSV 檔，尚未產出 silver。")
        return 1

    whitelist = _load_ccc_whitelist()
    ingested_at = now_iso()

    total_rows = 0
    discarded_dq11 = 0
    excluded_counts: Counter[str] = Counter()

    # pk -> (value_tuple, row_dict)
    records_by_pk: dict[tuple[str, str, str], tuple[tuple[str, ...], dict[str, Any]]] = {}
    conflicting_pks: set[tuple[str, str, str]] = set()
    conflict_samples: list[str] = []

    for csv_path in csv_files:
        rel = csv_path.relative_to(DATA_DIR)
        with csv_path.open("r", encoding="cp950", newline="") as f:
            reader = csv.reader(f)
            try:
                header = next(reader)
            except StopIteration:
                raise SystemExit(f"[GA30 錯誤] 檔案為空：{rel}")
            if header != EXPECTED_HEADER:
                raise SystemExit(
                    f"[GA30 錯誤] {rel} 標題列不符規格！\n"
                    f"  預期：{EXPECTED_HEADER}\n"
                    f"  實際：{header}"
                )

            for line_no, row in enumerate(reader, start=2):
                if not row or all(not c.strip() for c in row):
                    continue
                total_rows += 1

                # 0. 欄位數
                if len(row) != len(EXPECTED_HEADER):
                    excluded_counts["SCHEMA column_count"] += 1
                    continue

                flow_raw, date_raw, code_raw, _name_zh, _name_en, country_raw, usd_k_raw, twd_k_raw, weight_raw = row
                flow_s = flow_raw.strip()
                date_s = date_raw.strip()
                code_s = code_raw.strip()
                country_s = country_raw.strip()

                # 1. 進出口別
                if flow_s != EXPECTED_FLOW:
                    excluded_counts["SCHEMA not_import_flow"] += 1
                    continue

                # 2. DQ-11 合計列與空白號列/國家 → 丟棄
                if not code_s or country_s in TOTAL_COUNTRY_LABELS:
                    discarded_dq11 += 1
                    continue

                # 3. 日期轉換與範圍
                trade_month = _parse_roc_month(date_s)
                if trade_month is None:
                    excluded_counts["DQ-01 invalid_month"] += 1
                    continue
                if trade_month < MIN_MONTH or trade_month > MAX_MONTH:
                    excluded_counts["DQ-01 month_out_of_range"] += 1
                    continue

                # 4. 號列白名單＋有效期間
                entry, err_reason = _lookup_ccc(whitelist, code_s, trade_month)
                if err_reason is not None or entry is None:
                    excluded_counts[err_reason or "DQ-02 code_not_in_whitelist"] += 1
                    continue

                # 5. 數值解析與非負檢查
                usd_k = _parse_decimal(usd_k_raw)
                twd_k = _parse_decimal(twd_k_raw)
                weight = _parse_decimal(weight_raw)
                if usd_k is None or twd_k is None or weight is None:
                    excluded_counts["DQ-15 missing_value"] += 1
                    continue
                if usd_k < 0 or twd_k < 0 or weight < 0:
                    excluded_counts["DQ-04 negative_value"] += 1
                    continue

                # 6. 單位換算（DQ-10）
                value_usd = usd_k * Decimal("1000")
                value_twd = twd_k * Decimal("1000")

                row_dict = {
                    "trade_month": trade_month.isoformat(),
                    "roc_month": date_s,
                    "flow": "IMPORT",
                    "commodity_code": code_s,
                    "product_id": entry["product_id"],
                    "commodity_name_zh": entry["code_name"],
                    "country_name_zh": country_s,
                    "net_weight_kg": _fmt_decimal(weight),
                    "value_usd": _fmt_decimal(value_usd),
                    "value_twd": _fmt_decimal(value_twd),
                    "value_usd_k_raw": _fmt_decimal(usd_k),
                    "value_twd_k_raw": _fmt_decimal(twd_k),
                    "revision_status": "",
                    "revision_no": 1,
                    "ingested_at": ingested_at,
                }

                # 9. 主鍵去重與衝突排除（DQ-08）
                pk = (row_dict["trade_month"], code_s, country_s)
                val_sig = (
                    row_dict["net_weight_kg"],
                    row_dict["value_usd"],
                    row_dict["value_twd"],
                    row_dict["value_usd_k_raw"],
                    row_dict["value_twd_k_raw"],
                )
                if pk in conflicting_pks:
                    excluded_counts["DQ-08 duplicate_key_different_values"] += 1
                    continue
                if pk in records_by_pk:
                    prev_sig, _ = records_by_pk[pk]
                    if prev_sig != val_sig:
                        del records_by_pk[pk]
                        conflicting_pks.add(pk)
                        excluded_counts["DQ-08 duplicate_key_different_values"] += 2
                        conflict_samples.append(f"{pk} ({rel} 第{line_no}列)")
                    continue
                records_by_pk[pk] = (val_sig, row_dict)

    out_rows = [records_by_pk[k][1] for k in sorted(records_by_pk)]
    countries = sorted({r["country_name_zh"] for r in out_rows})

    imports_path = SILVER_DIR / "monthly_imports.csv"
    countries_path = SILVER_DIR / "countries.csv"
    n_imports = write_csv_rows(imports_path, MONTHLY_IMPORTS_FIELDS, out_rows)
    n_countries = write_csv_rows(
        countries_path,
        ["country_name_zh"],
        [{"country_name_zh": c} for c in countries],
    )

    print(f"\n[GA30 Transform] 完成：讀取 {len(csv_files)} 檔、共 {total_rows} 列")
    print(f"  輸出 monthly_imports.csv：{n_imports} 列")
    print(f"  輸出 countries.csv：{n_countries} 國")
    print(f"  丟棄合計列（DQ-11）：{discarded_dq11} 列")
    total_excluded = sum(excluded_counts.values())
    print(f"  排除筆數合計：{total_excluded} 列")
    for reason, cnt in sorted(excluded_counts.items()):
        print(f"    - {reason}: {cnt}")
    if conflict_samples:
        print("  DQ-08 主鍵衝突樣本（前 10 筆）：")
        for s in conflict_samples[:10]:
            print(f"    - {s}")

    # 各號列月份覆蓋統計
    expected_codes = sorted(
        code
        for code, entries in whitelist.items()
        if any(e["mapping_status"] == "approved" and e["series_role"] != "excluded" for e in entries)
    )
    cov: dict[str, set[str]] = defaultdict(set)
    for r in out_rows:
        cov[r["commodity_code"]].add(r["trade_month"])
    print("\n[GA30 號列月份覆蓋（2024-01 ~ 2026-11，共 35 個月）]")
    for code in expected_codes:
        months = cov.get(code, set())
        print(f"  - {code}: {len(months)}/{TOTAL_MONTHS} 個月有資料")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
