"""B 組 步驟 B1：主資料（products / markets / product_code_maps / 氣象測站）。

輸入：config/products_seed.csv、config/markets_seed.csv、config/product_code_map_seed.csv、
      config/weather_stations_seed.csv、config/weather_station_products_seed.csv
輸出：data/silver/products.csv、markets.csv、product_code_maps.csv、
      weather_stations.csv、weather_station_products.csv
A 組與 C 組的 Transform 都會讀 product_code_maps.csv，所以 B 組要最先跑這支。

執行：python -m pkg_b_seedling_master.build_master   （在 etl 資料夾下）
"""
from __future__ import annotations

import csv
import datetime as dt
from collections import defaultdict

from common.bronze import CONFIG_DIR, SILVER_DIR, EtlRun, read_csv

CODE_SYSTEMS = {"MOA_MARKET", "CCC", "MOA_SEEDLING"}
ROLES = {"domestic_member", "separate", "import_line", "excluded", "trade_member", "seedling"}
STATUSES = {"approved", "pending", "rejected"}
STATION_TYPES = {"cwb", "auto", "agr"}       # 署屬有人站 / 自動站 / 農業站
STATION_ROLES = {"market", "production"}


def _date(s: str, field: str, row_no: int) -> dt.date | None:
    if not s:
        return None
    try:
        return dt.date.fromisoformat(s)
    except ValueError:
        raise SystemExit(f"第 {row_no} 列 {field} 不是 YYYY-MM-DD：{s!r}")


def _yn(s: str, field: str, row_no: int) -> bool:
    if s not in ("Y", "N"):
        raise SystemExit(f"第 {row_no} 列 {field} 只能是 Y 或 N：{s!r}")
    return s == "Y"


def write(path, fields, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def main() -> None:
    with EtlRun("MASTER", "build") as run:
        products = read_csv(CONFIG_DIR / "products_seed.csv")
        markets = read_csv(CONFIG_DIR / "markets_seed.csv")
        maps = read_csv(CONFIG_DIR / "product_code_map_seed.csv")
        run.rows_in = len(products) + len(markets) + len(maps)
        pids = {p["product_id"] for p in products}
        if len(pids) != len(products):
            raise SystemExit("products_seed.csv 有重複的 product_id")

        out_maps = []
        periods = defaultdict(list)          # (code_system, code) → [(from, to)]
        bench = defaultdict(int)             # (product, code_system) → 代表規格數
        for i, r in enumerate(maps, start=2):   # 第 1 列是標題
            if r["product_id"] not in pids:
                raise SystemExit(f"第 {i} 列 product_id 不存在：{r['product_id']}")
            if r["code_system"] not in CODE_SYSTEMS:
                raise SystemExit(f"第 {i} 列 code_system 不認得：{r['code_system']}")
            if r["series_role"] not in ROLES:
                raise SystemExit(f"第 {i} 列 series_role 不認得：{r['series_role']}")
            if r["mapping_status"] not in STATUSES:
                raise SystemExit(f"第 {i} 列 mapping_status 不認得：{r['mapping_status']}")
            vf = _date(r["valid_from"], "valid_from", i)
            vt = _date(r["valid_to"], "valid_to", i)
            if vf and vt and vf > vt:
                raise SystemExit(f"第 {i} 列 valid_from 晚於 valid_to")
            in_total = _yn(r["in_domestic_total"], "in_domestic_total", i)
            is_bench = _yn(r["is_benchmark"], "is_benchmark", i)
            if in_total and r["series_role"] != "domestic_member":
                raise SystemExit(f"第 {i} 列：只有 domestic_member 能算進國產合計")
            if is_bench:
                if r["series_role"] != "domestic_member":
                    raise SystemExit(f"第 {i} 列：代表規格必須是國產合計的一員")
                bench[(r["product_id"], r["code_system"])] += 1
            # 同一代碼的有效期間不能重疊，否則一筆資料會對到兩個商品
            key = (r["code_system"], r["external_code"])
            lo, hi = vf or dt.date.min, vt or dt.date.max
            for a, b in periods[key]:
                if lo <= b and a <= hi:
                    raise SystemExit(f"第 {i} 列：{key} 有效期間與其他列重疊")
            periods[key].append((lo, hi))
            out_maps.append({
                "map_id": len(out_maps) + 1,
                "product_id": r["product_id"],
                "code_system": r["code_system"],
                "external_code": r["external_code"],
                "code_name": r["code_name"],
                "origin": r["origin"],
                "series_role": r["series_role"],
                "in_domestic_total": str(in_total).lower(),
                "is_benchmark": str(is_bench).lower(),
                "valid_from": r["valid_from"],
                "valid_to": r["valid_to"],
                "mapping_status": r["mapping_status"],
                "decision_note": r["decision_note"],
            })
        for k, n in bench.items():
            if n > 1:
                raise SystemExit(f"{k} 有 {n} 個代表規格，只能有一個")
        pending = [m["external_code"] for m in out_maps if m["mapping_status"] != "approved"]
        if pending:
            run.warn(f"尚未核准的代碼（Transform 會放進 quarantine）：{', '.join(pending)}")

        write(SILVER_DIR / "products.csv", ["product_id", "name_zh", "category"], products)
        write(SILVER_DIR / "markets.csv", ["market_code", "market_name", "name_in_source"], markets)
        write(SILVER_DIR / "product_code_maps.csv", list(out_maps[0].keys()), out_maps)
        run.rows_out = len(products) + len(markets) + len(out_maps)

        # ---------- 氣象測站（使用者 12-15 確認的 7 站；缺口寫在 gap_note） ----------
        stations = read_csv(CONFIG_DIR / "weather_stations_seed.csv")
        links = read_csv(CONFIG_DIR / "weather_station_products_seed.csv")
        run.rows_in += len(stations) + len(links)
        sids = {s["station_id"] for s in stations}
        if len(sids) != len(stations):
            raise SystemExit("weather_stations_seed.csv 有重複的 station_id")
        for i, s in enumerate(stations, start=2):
            if s["station_type"] not in STATION_TYPES or s["station_role"] not in STATION_ROLES:
                raise SystemExit(f"weather_stations_seed.csv 第 {i} 列 station_type/station_role 不認得")
        seen = set()
        for i, l in enumerate(links, start=2):
            if l["station_id"] not in sids or l["product_id"] not in pids:
                raise SystemExit(f"weather_station_products_seed.csv 第 {i} 列測站或商品不存在")
            if (l["station_id"], l["product_id"]) in seen:
                raise SystemExit(f"weather_station_products_seed.csv 第 {i} 列重複")
            seen.add((l["station_id"], l["product_id"]))
        write(SILVER_DIR / "weather_stations.csv", list(stations[0].keys()), stations)
        write(SILVER_DIR / "weather_station_products.csv", list(links[0].keys()), links)
        run.rows_out += len(stations) + len(links)


if __name__ == "__main__":
    main()
