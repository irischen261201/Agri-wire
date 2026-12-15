"""A 組 步驟 A4：Transform 休市日 → silver/market_closures.csv，並和行情核對。

  - 只取「臺北市果菜批發市場」，展開成臺北一 109、臺北二 104 各一列
  - 民國年與西元年必須一致、日期合法（DQ-01），只留 2024-01-01 以後
  - 唯一鍵 closure_date + market_code（DQ-08）
  - 有 silver/market_prices.csv 時順便核對（DQ-09）：
      休市日卻有交易 → 警告；非休市日卻沒有任何交易 → 列出，可能是漏抓或臨時休市

執行：python -m pkg_a_market.transform_closure
"""
from __future__ import annotations

import csv
import datetime as dt

from common.bronze import (DATA_DIR, MVP_START, QUARANTINE_DIR, SILVER_DIR, TZ_TAIPEI, EtlRun,
                           documents_of_run, now_iso, read_csv)

PARSER_VERSION = "ds09-transform-1.0"
FRUIT_VEG = "臺北市果菜批發市場"
MARKETS = {"109": "臺北一", "104": "臺北二"}
SILVER_FIELDS = ["closure_date", "roc_date", "market_code", "market_name", "source_market_name",
                 "source_document_id", "parser_version", "ingested_at"]
QUAR_FIELDS = ["reason", "source_document_id", "raw"]


def main() -> None:
    today = dt.datetime.now(TZ_TAIPEI).date()
    with EtlRun("DS09", "transform") as run:
        _, docs = documents_of_run("DS09")
        doc = docs[-1]
        rows, quarantine, seen = [], [], set()
        with (DATA_DIR / doc["file_path"]).open(encoding="utf-8-sig", newline="") as f:
            for x in csv.DictReader(f):
                run.rows_in += 1
                if (x.get("市場名稱") or "").strip() != FRUIT_VEG:
                    continue                                   # 家禽、魚類、花卉市場不用
                try:
                    d = dt.date(int(x["西元年"]), int(x["月"]), int(x["日"]))
                    if int(x["民國年"]) + 1911 != d.year:
                        raise ValueError
                except (KeyError, ValueError):
                    quarantine.append({"reason": "DQ-01 invalid_date", "source_document_id": doc["source_document_id"], "raw": str(x)})
                    continue
                if d < MVP_START:
                    continue
                for mc, name in MARKETS.items():
                    if (d, mc) in seen:
                        continue                               # 完全相同的重複只留一筆
                    seen.add((d, mc))
                    rows.append({"closure_date": d.isoformat(),
                                 "roc_date": f"{d.year - 1911:03d}.{d.month:02d}.{d.day:02d}",
                                 "market_code": mc, "market_name": name, "source_market_name": FRUIT_VEG,
                                 "source_document_id": doc["source_document_id"],
                                 "parser_version": PARSER_VERSION, "ingested_at": now_iso()})
        rows.sort(key=lambda r: (r["closure_date"], r["market_code"]))
        with (SILVER_DIR / "market_closures.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS)
            w.writeheader()
            w.writerows(rows)
        with (QUARANTINE_DIR / "market_closures_quarantine.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=QUAR_FIELDS)
            w.writeheader()
            w.writerows(quarantine)
        run.rows_out, run.rows_quarantine = len(rows), len(quarantine)
        if quarantine:
            run.warn(f"quarantine DQ-01 invalid_date: {len(quarantine)} 筆")
        print(f"  休市日（2024-01-01 起，每市場）：{len(rows) // 2} 天")

        # 和行情核對（DQ-09：休市不補零，也要分得出休市與缺資料）
        prices = read_csv(SILVER_DIR / "market_prices.csv")
        if not prices:
            print("  （還沒有 market_prices.csv，略過核對）")
            return
        closed = {(r["closure_date"], r["market_code"]) for r in rows}
        traded = {(p["trade_date"], p["market_code"]) for p in prices}
        last = max(p["trade_date"] for p in prices)
        for mc in MARKETS:
            bad = sorted(d for d, m in closed & traded if m == mc)
            if bad:
                run.warn(f"{mc} 休市日卻有交易 {len(bad)} 天：{', '.join(bad[:10])}")
            gaps, d = [], MVP_START
            while d.isoformat() <= last and d <= today:
                k = (d.isoformat(), mc)
                if k not in traded and k not in closed:
                    gaps.append(d.isoformat())
                d += dt.timedelta(days=1)
            if gaps:
                run.warn(f"{mc} 非休市日卻沒有交易 {len(gaps)} 天（漏抓或臨時休市）：{', '.join(gaps[:10])}")
            else:
                print(f"  {mc}：無交易日全部都是休市日，核對通過")


if __name__ == "__main__":
    main()
