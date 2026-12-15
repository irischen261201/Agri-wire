"""（可選）把 data/silver 與 data/meta 的 CSV 載入 PostgreSQL。

做法：建表（schema.sql，已存在就略過）→ 在「同一個交易」裡清空要載入的表 → 用 COPY 匯入 CSV。
任何一步失敗就整批 rollback，資料庫維持原狀，所以可以放心重跑。
MVP 每次都是整表重載（CSV 本身就是完整結果），不做增量。

前置：
  1. pip install -r requirements.txt
  2. etl/.env 加一行（不要進 Git）：
       DATABASE_URL=postgresql+psycopg://使用者:密碼@localhost:5432/agriwire
  3. 三組的 data\\silver、data\\meta 都已合併到同一個 data\\ 資料夾

執行（在 etl\\ 資料夾下）：
  python -m load.load_postgres              # 載入全部
  python -m load.load_postgres --dry-run    # 只檢查 CSV 是否齊全，不連資料庫
"""
from __future__ import annotations

import argparse
import csv
import io
from pathlib import Path

from common.bronze import ETL_ROOT, META_DIR, SILVER_DIR, load_env

# 載入順序 = 外鍵相依順序（父表在前）
TABLES: list[tuple[str, list[Path] | Path]] = [
    ("products", SILVER_DIR / "products.csv"),
    ("markets", SILVER_DIR / "markets.csv"),
    ("product_code_maps", SILVER_DIR / "product_code_maps.csv"),
    ("countries", SILVER_DIR / "countries.csv"),
    ("source_documents", sorted(META_DIR.glob("source_documents_*.csv"))),
    ("etl_runs", sorted(META_DIR.glob("etl_runs_*.csv"))),
    ("market_prices", SILVER_DIR / "market_prices.csv"),
    ("market_closures", SILVER_DIR / "market_closures.csv"),
    ("seedling_reports", SILVER_DIR / "seedling_reports.csv"),
    ("monthly_imports", SILVER_DIR / "monthly_imports.csv"),
    ("weather_stations", SILVER_DIR / "weather_stations.csv"),
    ("weather_station_products", SILVER_DIR / "weather_station_products.csv"),
    ("weather_daily", SILVER_DIR / "weather_daily.csv"),
    ("typhoon_events", SILVER_DIR / "typhoon_events.csv"),
    ("typhoon_warning_snapshots", SILVER_DIR / "typhoon_warning_snapshots.csv"),
]
# 這幾張可以晚一點才有（CODiS 下載是「有空再做」、DS05 要人工抄錄、DS06 是快照）：
# 檔案不存在時跳過，不擋其他表載入
ALL_TABLES = [n for n, _ in TABLES]   # 全部都清空，避免略過的表殘留舊資料
OPTIONAL = {"weather_daily", "typhoon_events", "typhoon_warning_snapshots"}


def csv_payload(paths) -> tuple[list[str], str]:
    """合併一個或多個同欄位 CSV，回傳 (欄位, 不含標題的 CSV 文字)。"""
    paths = paths if isinstance(paths, list) else [paths]
    header, buf = None, io.StringIO()
    w = csv.writer(buf)
    for p in paths:
        with p.open(encoding="utf-8-sig", newline="") as f:
            r = csv.reader(f)
            h = next(r)
            if header is None:
                header = h
            elif h != header:
                raise SystemExit(f"{p} 欄位和同表其他檔不同")
            for row in r:
                w.writerow(row)
    return header or [], buf.getvalue()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    for name, ps in list(TABLES):
        if name in OPTIONAL and not ps.exists():
            print(f"  （略過 {name}：還沒有 {ps.name}）")
            TABLES.remove((name, ps))
    missing = [str(p) for _, ps in TABLES for p in (ps if isinstance(ps, list) else [ps]) if not p.exists()]
    missing += [f"meta/{n}_*.csv" for n, ps in TABLES if isinstance(ps, list) and not ps]
    if missing:
        raise SystemExit("缺少檔案，請先合併三組的 data 資料夾：\n  " + "\n  ".join(missing))
    payloads = {name: csv_payload(ps) for name, ps in TABLES}
    for name, (cols, body) in payloads.items():
        print(f"  {name}: {body.count(chr(10))} 列")
    if args.dry_run:
        return

    import sqlalchemy as sa   # 只有真的要載入時才需要
    engine = sa.create_engine(load_env("DATABASE_URL"))
    schema_sql = (ETL_ROOT / "load" / "schema.sql").read_text(encoding="utf-8")
    with engine.begin() as conn:                       # 一個交易；出錯自動 rollback
        conn.exec_driver_sql(schema_sql)
        names = ", ".join(f"silver.{n}" for n in ALL_TABLES)
        conn.exec_driver_sql(f"TRUNCATE {names}")
        raw = conn.connection.driver_connection        # psycopg 3 連線，用 COPY 最快
        with raw.cursor() as cur:
            for name, (cols, body) in payloads.items():
                col_sql = ", ".join(cols)
                # CSV 中未加引號的空字串 → NULL（缺值不補零）
                with cur.copy(f"COPY silver.{name} ({col_sql}) FROM STDIN WITH (FORMAT csv)") as cp:
                    cp.write(body)
        for name, _ in TABLES:
            n = conn.exec_driver_sql(f"SELECT count(*) FROM silver.{name}").scalar()
            print(f"  已載入 silver.{name}: {n} 列")
    print("完成。")


if __name__ == "__main__":
    main()
