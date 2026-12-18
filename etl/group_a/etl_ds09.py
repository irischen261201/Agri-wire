from __future__ import annotations

import csv
import os
import shutil
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

API_URL = "https://data.taipei/api/v1/dataset/f2adaf90-9656-44d5-98f3-9e7ff7feecde"
TARGET_MARKET = "臺北市果菜批發市場"
START_DATE = date(2024, 1, 1)   # 113.01.01
END_DATE = date(2026, 11, 30)   # 115.11.30

MARKET_MAPPING = [
    ("109", "台北一"),
    ("104", "台北二"),
]

CSV_COLUMNS = [
    "closure_date",
    "roc_date",
    "market_code",
    "market_name",
    "source_market_name",
    "ingested_at",
]

TZ_TAIPEI = timezone(timedelta(hours=8))

# 專案根目錄：Agri-wire/etl/group_a/etl_ds09.py -> parents[2] 即為 Agri-wire
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# 預設輸出目錄（可在此修改，或透過環境變數 DS09_OUTPUT_DIR 指定）
DEFAULT_OUTPUT_BASE_DIR = PROJECT_ROOT / "etl" / "data" / "bronze" / "DS09"
OUTPUT_BASE_DIR = Path(os.getenv("DS09_OUTPUT_DIR", str(DEFAULT_OUTPUT_BASE_DIR)))


def fetch_api_records(limit: int = 1000) -> list[dict]:
    """透過 GET 分頁抓取臺北市資料大平臺休市日 JSON。"""
    records: list[dict] = []
    offset = 0

    while True:
        params = {
            "scope": "resourceAquire",
            "q": TARGET_MARKET,
            "limit": limit,
            "offset": offset,
        }
        resp = requests.get(API_URL, params=params, timeout=30)
        resp.raise_for_status()
        payload = resp.json()

        batch = payload.get("result", {}).get("results", [])
        if not batch:
            break

        records.extend(batch)
        if len(batch) < limit:
            break
        offset += limit

    return records


def transform_records(raw_records: list[dict], ingested_at: str) -> list[dict]:
    """篩選目標市場與日期區間，並展開為台北一(109)與台北二(104)。"""
    unique_dates: dict[date, tuple[int, int, int, str]] = {}

    for rec in raw_records:
        source_name = str(rec.get("市場名稱", "")).strip()
        if source_name != TARGET_MARKET:
            continue

        roc_year = int(rec["民國年"])
        ad_year = int(rec["西元年"])
        month = int(rec["月"])
        day = int(rec["日"])

        closure_dt = date(ad_year, month, day)
        if START_DATE <= closure_dt <= END_DATE:
            unique_dates[closure_dt] = (roc_year, month, day, source_name)

    output_rows: list[dict] = []
    for closure_dt in sorted(unique_dates.keys()):
        roc_year, month, day, source_name = unique_dates[closure_dt]
        closure_date_str = closure_dt.strftime("%Y-%m-%d")
        roc_date_str = f"{roc_year:03d}.{month:02d}.{day:02d}"

        for market_code, market_name in MARKET_MAPPING:
            output_rows.append(
                {
                    "closure_date": closure_date_str,
                    "roc_date": roc_date_str,
                    "market_code": market_code,
                    "market_name": market_name,
                    "source_market_name": source_name,
                    "ingested_at": ingested_at,
                }
            )

    return output_rows


def save_bronze_csv(
    rows: list[dict],
    base_dir: Path = OUTPUT_BASE_DIR,
    filename: str = "market_closures.csv",
) -> Path:
    """先寫入暫存 CSV，完成後依建檔完成時間建立 YYYYmmddTHHMMSS 目錄並存檔。"""
    base_dir = Path(base_dir)
    completed_at = datetime.now(TZ_TAIPEI)
    folder_name = completed_at.strftime("%Y%m%dT%H%M%S")
    target_dir = base_dir / folder_name
    target_dir.mkdir(parents=True, exist_ok=True)
    target_path = target_dir / filename

    # 暫存檔放在目標資料夾內，避免跨磁碟或跨檔案系統搬移失敗
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8-sig",
        newline="",
        suffix=".tmp",
        dir=target_dir,
        delete=False,
    ) as tmp_file:
        writer = csv.DictWriter(tmp_file, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
        tmp_path = Path(tmp_file.name)

    shutil.move(str(tmp_path), str(target_path))
    return target_path


def main() -> None:
    ingested_at = datetime.now(TZ_TAIPEI).isoformat(timespec="seconds")
    raw_records = fetch_api_records(limit=1000)
    rows = transform_records(raw_records, ingested_at=ingested_at)
    output_path = save_bronze_csv(rows, base_dir=OUTPUT_BASE_DIR)
    print(f"已完成寫入：{output_path}（共 {len(rows)} 筆）")


if __name__ == "__main__":
    main()