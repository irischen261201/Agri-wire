"""B 組 步驟 B6：清洗 CODiS 逐日資料 → data/silver/weather_daily.csv

規則
  - 檔名 <測站>-YYYY-MM.csv 決定測站與月份；測站必須在 silver/weather_stations.csv（先跑 build_master）
  - 用「中文欄名」找欄位，不用欄位位置（每站欄位不同，CODiS 會拿掉全空的欄）
  - 只留 2024-01-01 以後（MVP_START）
  - 特殊符號（DQ-15，缺值不補零）：數值欄放 NULL，原符號放在 *_code 欄
        T＝微量雨（<0.5 mm）  x＝儀器故障  &＝併入後一筆累積  V＝風向不定  /＝不明  --＝無觀測
        NO_COLUMN＝這個測站的檔沒有這個欄位
  - 同一測站同一月份下載過好幾次時，只用「最後下載」的那個檔（月中下載的當月檔會被月底重下載取代）
  - 範圍檢查不過、最低溫 > 最高溫 → 放進 quarantine/weather_daily_quarantine.csv
  - 結尾會列出缺少的「測站×月份」，方便補下載

執行：python -m pkg_b_seedling_master.transform_weather [--end-month 2026-11]
"""
from __future__ import annotations

import argparse
import calendar
import csv
import datetime as dt
import io
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path

from common.bronze import (DATA_DIR, MVP_END, MVP_END_MONTH, MVP_START, SILVER_DIR, EtlRun, quarantine_row, write_quarantine,
                           documents_of_run, now_iso, read_csv)

# 欄位：(輸出名, CODiS 中文欄名, CODiS 英文欄名, 合理範圍)
ELEMENTS = [
    ("temp_mean_c", "氣溫(℃)", "Temperature", (Decimal("-30"), Decimal("45"))),
    ("temp_max_c", "最高氣溫(℃)", "T Max", (Decimal("-30"), Decimal("45"))),
    ("temp_min_c", "最低氣溫(℃)", "T Min", (Decimal("-30"), Decimal("45"))),
    ("wind_speed_ms", "風速(m/s)", "WS", (Decimal("0"), Decimal("75"))),
    ("gust_ms", "最大瞬間風(m/s)", "WSGust", (Decimal("0"), Decimal("100"))),
    ("precip_mm", "降水量(mm)", "Precp", (Decimal("0"), Decimal("1500"))),
]
SPECIAL = {"T", "x", "X", "&", "V", "/", "--", ""}

SILVER_FIELDS = (["station_id", "obs_date"]
                 + [e[0] for e in ELEMENTS] + [e[0] + "_code" for e in ELEMENTS]
                 + ["source_document_id", "ingested_at"])
FILE_RE = re.compile(r"^([0-9A-Z]{6})-(\d{4})-(\d{2})\.csv$", re.I)


def norm(s: str) -> str:
    return re.sub(r"\s+", "", s or "")


def parse_file(content: bytes):
    """回傳 (欄名→欄位位置, 資料列[])。資料列＝第一格是 1–31 的列。"""
    text = content.decode("utf-8-sig")
    rows = list(csv.reader(io.StringIO(text)))
    colmap: dict[str, int] = {}
    for r in rows[:5]:                       # 標題在前幾列（中文一列，可能還有英文一列）
        for i, c in enumerate(r):
            colmap.setdefault(norm(c), i)
    data = [r for r in rows if r and re.fullmatch(r"\d{1,2}", r[0].strip())]
    if not any(k.startswith("觀測時間") or k == "ObsTime" for k in colmap):
        raise ValueError("找不到「觀測時間」標題列，不像 CODiS 逐日月報表")
    return colmap, data


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--end-month", default=MVP_END_MONTH, help="檢查完整度到哪個月（YYYY-MM，預設 MVP_END 的月份）")
    args = ap.parse_args()

    stations = {s["station_id"] for s in read_csv(SILVER_DIR / "weather_stations.csv")}
    if not stations:
        raise SystemExit("找不到 silver/weather_stations.csv，請先跑 build_master")
    _, docs = documents_of_run("DS07", all_runs=True)

    # 同測站同月份只留最後下載的檔
    latest: dict[tuple[str, str, str], dict] = {}
    with EtlRun("DS07", "transform") as run:
        for d in docs:
            m = FILE_RE.match(Path(d["file_path"]).name)
            if not m:
                run.warn(f"檔名不是 <測站>-YYYY-MM.csv，略過：{d['file_path']}")
                continue
            key = (m.group(1).upper(), m.group(2), m.group(3))
            if key not in latest or d["retrieved_at"] > latest[key]["retrieved_at"]:
                latest[key] = d
        superseded = len(docs) - len(latest)
        if superseded:
            print(f"  {superseded} 個舊下載檔被較新的同月檔取代")

        out, bad = [], []
        ingested = now_iso()
        for (sid, yy, mm), d in sorted(latest.items()):
            if sid not in stations:
                run.warn(f"{sid} 不在測站表，略過 {d['file_path']}")
                continue
            try:
                colmap, data = parse_file((DATA_DIR / d["file_path"]).read_bytes())
            except (ValueError, UnicodeDecodeError) as e:
                run.warn(f"{d['file_path']} 解析失敗：{e}")
                continue
            idx = {}
            for name, zh, en, _ in ELEMENTS:
                idx[name] = colmap.get(norm(zh), colmap.get(norm(en)))
            missing = [n for n, i in idx.items() if i is None]
            if missing:
                run.warn(f"{d['file_path']} 沒有欄位 {missing}，這些欄記為 NO_COLUMN")
            last_day = calendar.monthrange(int(yy), int(mm))[1]
            for r in data:
                run.rows_in += 1
                day = int(r[0])
                rec = {"station_id": sid, "source_document_id": d["source_document_id"],
                       "ingested_at": ingested}
                if not 1 <= day <= last_day:
                    bad.append(quarantine_row("weather_daily", "DQ-01 invalid_day", d["source_document_id"],
                                              {"file": d["file_path"], "cells": r}, f"{sid}|{yy}-{mm}-{day:02d}",
                                              "日期不存在（例如 2 月 30 日）"))
                    continue
                obs = dt.date(int(yy), int(mm), day)
                if obs < MVP_START or obs > MVP_END:
                    continue
                rec["obs_date"] = obs.isoformat()
                reasons = []
                for name, _, _, (lo, hi) in ELEMENTS:
                    i = idx[name]
                    raw = r[i].strip() if i is not None and i < len(r) else None
                    rec[name], rec[name + "_code"] = "", ""
                    if raw is None:
                        rec[name + "_code"] = "NO_COLUMN"
                    elif raw in SPECIAL:
                        rec[name + "_code"] = raw or "--"
                    else:
                        try:
                            v = Decimal(raw)
                        except InvalidOperation:
                            reasons.append((f"DQ-15 {name}_not_number", f"{name} 不是數字（原值 {raw}）"))
                            continue
                        if not lo <= v <= hi:
                            reasons.append((f"DQ-04 {name}_out_of_range", f"{name} 超出合理範圍 {lo}～{hi}（原值 {raw}）"))
                        rec[name] = str(v)
                if rec["temp_min_c"] and rec["temp_max_c"] and \
                        Decimal(rec["temp_min_c"]) > Decimal(rec["temp_max_c"]):
                    reasons.append(("DQ-07 temp_min_gt_max", "最低溫高於最高溫"))
                if reasons:
                    bad.append(quarantine_row("weather_daily", "; ".join(c for c, _ in reasons), d["source_document_id"],
                                              {"file": d["file_path"], "cells": r}, f"{sid}|{rec['obs_date']}",
                                              "；".join(t for _, t in reasons)))
                else:
                    out.append(rec)

        # 同測站同日不可重複（同月只用一個檔，正常不會發生）
        seen = set()
        for rec in out:
            k = (rec["station_id"], rec["obs_date"])
            if k in seen:
                raise SystemExit(f"重複的測站日期：{k}")
            seen.add(k)

        with (SILVER_DIR / "weather_daily.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS)
            w.writeheader()
            w.writerows(sorted(out, key=lambda x: (x["station_id"], x["obs_date"])))
        write_quarantine("weather_daily", bad, run)
        run.rows_out = len(out)
        if bad:
            run.warn(f"{len(bad)} 列進 quarantine，請看 weather_daily_quarantine.csv")

        # 完整度：每站從 2024-01 到 end-month 每個月都要有檔
        ey, em = map(int, args.end_month.split("-"))
        months, y, m = [], MVP_START.year, MVP_START.month
        while (y, m) <= (ey, em):
            months.append((f"{y:04d}", f"{m:02d}"))
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        have = {(s, yy, mm) for (s, yy, mm) in latest}
        for sid in sorted(stations):
            lack = [f"{yy}-{mm}" for yy, mm in months if (sid, yy, mm) not in have]
            print(f"  {sid}: {len(months) - len(lack)}/{len(months)} 個月" + (f"，缺 {', '.join(lack)}" if lack else ""))
            if lack:
                run.warn(f"{sid} 缺 {len(lack)} 個月")


if __name__ == "__main__":
    main()
