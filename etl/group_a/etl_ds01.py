import csv
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# =========================
# 1. 基本設定與對應表
# =========================
API_URL = "https://data.moa.gov.tw/api/v1/AgriProductsTransType/"
TZ_TAIPEI = timezone(timedelta(hours=8))

START_DATE = date(2024, 1, 1)   # 113.01.01
END_DATE = date(2026, 11, 30)   # 115.11.30

# 輸出根目錄設定（預設為 etl/data/bronze/DS01）：
# - 若填相對路徑（例如 Path("custom_out/DS01")），會相對於 etl/ 目錄解析
# - 若填絕對路徑（例如 Path("/tmp/agri_out/DS01") 或 Path("D:/data/DS01")），會直接使用該路徑
OUTPUT_BASE_DIR: Optional[Path] = None

TARGET_MARKETS = {"台北一", "台北二"}

PRODUCT_MAP: Dict[str, str] = {
    # CABBAGE (14)
    **{c: "CABBAGE" for c in [
        "LA1", "LA2", "LA3", "LA7", "LA0", "LA9",
        "LA90", "LA91", "LA92", "LA93", "LA94", "LA95", "LA96", "LA97",
    ]},
    # CHN_CABBAGE (5)
    **{c: "CHN_CABBAGE" for c in ["LC1", "LC3", "LC9", "LC90", "LC93"]},
    # CAULIFLOWER (3)
    **{c: "CAULIFLOWER" for c in ["FB1", "FB11", "FB2"]},
    # SCALLION (5)
    **{c: "SCALLION" for c in ["SE1", "SE2", "SE3", "SE4", "SE6"]},
    # ORANGE (5)
    **{c: "ORANGE" for c in ["E0", "E1", "E2", "E3", "E9"]},
    # APPLE (12)
    **{c: "APPLE" for c in [
        "X0", "X1", "X2", "X3", "X4",
        "X09", "X19", "X29", "X39", "X49", "X59", "X69",
    ]},
    # CHERRY (1)
    "839": "CHERRY",
}

TARGET_CROP_CODES = set(PRODUCT_MAP.keys())

IMPORT_CODES = {
    "LA0", "LA9", "LA90", "LA91", "LA92", "LA93", "LA94", "LA95", "LA96", "LA97",
    "LC9", "LC90", "LC93", "E9", "X69", "839",
}

SEPARATE_CODES = {"FB1", "FB11", "FB2"}

IN_DOMESTIC_TOTAL_TRUE = {
    "LA1", "LA2", "LA3", "LA7",
    "LC1", "LC3",
    "FB1", "FB11", "FB2",
    "SE1", "SE2", "SE3", "SE4", "SE6",
    "E0", "E1", "E2", "E3",
    "X0", "X1", "X2", "X3", "X4",
}

BENCHMARK_CODES = {"LA1", "LC1", "SE6", "E1"}

CSV_COLUMNS = [
    "trade_date",
    "roc_date",
    "market_code",
    "market_name",
    "product_id",
    "crop_code",
    "crop_name",
    "tc_type",
    "origin",
    "series_role",
    "in_domestic_total",
    "is_benchmark",
    "upper_price",
    "middle_price",
    "lower_price",
    "avg_price",
    "volume_kg",
    "revision_no",
    "ingested_at",
]


# =========================
# 2. 工具函式
# =========================
def create_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def to_roc_date(d: date) -> str:
    return f"{d.year - 1911:03d}.{d.month:02d}.{d.day:02d}"


def parse_roc_date(roc_str: str) -> Optional[date]:
    parts = roc_str.strip().split(".")
    if len(parts) != 3:
        return None
    try:
        year = int(parts[0]) + 1911
        month = int(parts[1])
        day = int(parts[2])
        return date(year, month, day)
    except ValueError:
        return None


def iter_year_ranges(start: date, end: date):
    """按年分段（搭配 CropCode 查詢，單次最多約 300 筆，不需深分頁）。"""
    for year in range(start.year, end.year + 1):
        chunk_start = max(start, date(year, 1, 1))
        chunk_end = min(end, date(year, 12, 31))
        yield chunk_start, chunk_end


def format_numeric(value, decimals: int) -> str:
    if value is None or value == "":
        return ""
    return f"{float(value):.{decimals}f}"


def get_origin(crop_code: str) -> str:
    return "import" if crop_code in IMPORT_CODES else "domestic"


def get_series_role(crop_code: str) -> str:
    if crop_code in IMPORT_CODES:
        return "import_line"
    if crop_code in SEPARATE_CODES:
        return "separate"
    return "domestic_member"


def resolve_output_base_dir(script_file: Path, custom_base_dir: Optional[Path]) -> Path:
    """解析輸出根目錄；若未指定則預設為 etl/data/bronze/DS01。"""
    # etl_ds01.py 位於 etl/group_a/，parents[1] 即為 etl/
    etl_dir = script_file.resolve().parents[1]
    if custom_base_dir is None:
        return etl_dir / "data" / "bronze" / "DS01"
    if custom_base_dir.is_absolute():
        return custom_base_dir
    return etl_dir / custom_base_dir


# =========================
# 3. 抓取與轉換主流程
# =========================
def fetch_chunk(
    session: requests.Session,
    market_name: str,
    crop_code: str,
    start_roc: str,
    end_roc: str,
    max_retries: int = 4,
) -> List[dict]:
    records: List[dict] = []
    page = 1

    while True:
        params = {
            "Start_time": start_roc,
            "End_time": end_roc,
            "MarketName": market_name,
            "CropCode": crop_code,
            "Page": page,
        }

        payload = None
        for attempt in range(1, max_retries + 1):
            resp = session.get(API_URL, params=params, timeout=30)
            resp.raise_for_status()
            payload = resp.json()

            if payload.get("RS") == "OK":
                break

            wait_sec = 2 * attempt
            print(f"  [警告] API 回傳 {payload.get('RS')}，{wait_sec} 秒後重試 ({attempt}/{max_retries})... params={params}")
            time.sleep(wait_sec)
        else:
            raise RuntimeError(f"API 多次重試仍回傳異常: {payload} (params={params})")

        data = payload.get("Data") or []
        if not data:
            break

        records.extend(data)

        if not payload.get("Next", False):
            break

        page += 1
        time.sleep(0.5)

    return records


def transform_record(raw: dict, ingested_at: str) -> Optional[dict]:
    market_name = (raw.get("MarketName") or "").strip()
    crop_code = (raw.get("CropCode") or "").strip()
    roc_date = (raw.get("TransDate") or "").strip()

    if market_name not in TARGET_MARKETS:
        return None
    if crop_code not in TARGET_CROP_CODES:
        return None

    parsed_date = parse_roc_date(roc_date)
    if parsed_date is None or not (START_DATE <= parsed_date <= END_DATE):
        return None

    return {
        "trade_date": parsed_date.strftime("%Y-%m-%d"),
        "roc_date": roc_date,
        "market_code": (raw.get("MarketCode") or "").strip(),
        "market_name": market_name,
        "product_id": PRODUCT_MAP[crop_code],
        "crop_code": crop_code,
        "crop_name": (raw.get("CropName") or "").strip(),
        "tc_type": (raw.get("TcType") or "").strip(),
        "origin": get_origin(crop_code),
        "series_role": get_series_role(crop_code),
        "in_domestic_total": crop_code in IN_DOMESTIC_TOTAL_TRUE,
        "is_benchmark": crop_code in BENCHMARK_CODES,
        "upper_price": format_numeric(raw.get("Upper_Price"), 4),
        "middle_price": format_numeric(raw.get("Middle_Price"), 4),
        "lower_price": format_numeric(raw.get("Lower_Price"), 4),
        "avg_price": format_numeric(raw.get("Avg_Price"), 4),
        "volume_kg": format_numeric(raw.get("Trans_Quantity"), 3),
        "revision_no": 1,
        "ingested_at": ingested_at,
    }


def main():
    session = create_session()
    raw_all: List[dict] = []

    print(f"開始抓取資料：{to_roc_date(START_DATE)} ~ {to_roc_date(END_DATE)}")
    for chunk_start, chunk_end in iter_year_ranges(START_DATE, END_DATE):
        s_roc = to_roc_date(chunk_start)
        e_roc = to_roc_date(chunk_end)
        for market in sorted(TARGET_MARKETS):
            for crop_code in sorted(TARGET_CROP_CODES):
                rows = fetch_chunk(session, market, crop_code, s_roc, e_roc)
                raw_all.extend(rows)
                if rows:
                    print(f"[{market}][{crop_code}] {s_roc} ~ {e_roc}：取得 {len(rows)} 筆")
                time.sleep(0.3)

    # 寫入時間與轉換
    ingested_at = datetime.now(TZ_TAIPEI).isoformat(timespec="seconds")

    # 轉換並依 (trade_date, market_code, crop_code, tc_type) 去重
    dedup_map = {}
    for raw in raw_all:
        row = transform_record(raw, ingested_at)
        if row is not None:
            key = (row["trade_date"], row["market_code"], row["crop_code"], row["tc_type"])
            dedup_map[key] = row

    cleaned_rows = sorted(
        dedup_map.values(),
        key=lambda r: (r["trade_date"], r["market_code"], r["crop_code"], r["tc_type"]),
    )

    base_dir = resolve_output_base_dir(Path(__file__), OUTPUT_BASE_DIR)
    base_dir.mkdir(parents=True, exist_ok=True)
    tmp_csv = base_dir / ".market_prices.tmp.csv"

    with tmp_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(cleaned_rows)

    # 依 CSV 建檔完成時間建立最終路徑：<OUTPUT_BASE_DIR>/YYYYmmddTHHMMSS/market_prices.csv
    completed_ts = datetime.now(TZ_TAIPEI).strftime("%Y%m%dT%H%M%S")
    final_dir = base_dir / completed_ts
    final_dir.mkdir(parents=True, exist_ok=True)
    final_csv = final_dir / "market_prices.csv"
    tmp_csv.replace(final_csv)

    print(f"完成！共寫入 {len(cleaned_rows)} 筆資料至：{final_csv}")


if __name__ == "__main__":
    main()