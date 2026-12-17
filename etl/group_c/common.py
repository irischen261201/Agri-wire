"""C 組共用工具：路徑、時間格式、Bronze 存證（依 2026-12-17 修訂規格，無 meta/隔離檔）。"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import os
import re
from pathlib import Path
from typing import Iterable

try:
    from dotenv import load_dotenv as _dotenv_load
except ImportError:
    _dotenv_load = None

REPO = Path(__file__).resolve().parents[2]
ETL_DIR = REPO / "etl"
ENV_PATH = ETL_DIR / ".env"
DATA_DIR = ETL_DIR / "data"
INBOX_DIR = DATA_DIR / "inbox"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
SPEC_CONFIG_DIR = REPO / "spec" / "config"

TAIPEI_TZ = dt.timezone(dt.timedelta(hours=8))


def load_env() -> None:
    """載入 etl/.env（若存在），不覆蓋既有系統環境變數。"""
    if not ENV_PATH.exists():
        return
    if _dotenv_load is not None:
        _dotenv_load(ENV_PATH, override=False)
        return
    # 備援：環境未安裝 python-dotenv 時自行解析 KEY=VALUE
    for line in ENV_PATH.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def now_taipei() -> dt.datetime:
    return dt.datetime.now(TAIPEI_TZ).replace(microsecond=0)


def now_iso() -> str:
    return now_taipei().isoformat()


def now_folder_ts() -> str:
    """回傳 bronze 用的抓取時間資料夾名稱：YYYYmmddTHHMMSS（臺北時間）。"""
    return now_taipei().strftime("%Y%m%dT%H%M%S")


def parse_folder_ts_iso(folder_name: str) -> str:
    """將 bronze 資料夾名 YYYYmmddTHHMMSS（或含後綴）轉為含 +08:00 的 ISO 時間。"""
    m = re.match(r"^(\d{8}T\d{6})", folder_name)
    if not m:
        raise ValueError(f"無法從 bronze 資料夾名稱解析抓取時間：{folder_name!r}")
    parsed = dt.datetime.strptime(m.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=TAIPEI_TZ)
    return parsed.isoformat()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def write_csv_rows(path: Path, fieldnames: list[str], rows: Iterable[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def copy_inbox_to_bronze(source_key: str, inbox_subdir: str, glob_pattern: str = "*.csv") -> list[Path]:
    """將 inbox/<inbox_subdir>/ 的檔案原封不動複製到 bronze/<source_key>/<YYYYmmddTHHMMSS>/。

    若 bronze 內已存在「檔名與 SHA-256 都相同」的檔案則跳過，確保可重跑且不覆寫舊檔（DQ-13）。
    """
    src_dir = INBOX_DIR / inbox_subdir
    if not src_dir.exists():
        return []

    bronze_root = BRONZE_DIR / source_key
    existing: set[tuple[str, str]] = set()
    if bronze_root.exists():
        for p in bronze_root.rglob(glob_pattern):
            if p.is_file():
                existing.add((p.name, sha256_bytes(p.read_bytes())))

    to_copy: list[tuple[Path, bytes]] = []
    for src in sorted(src_dir.glob(glob_pattern)):
        if not src.is_file():
            continue
        raw = src.read_bytes()
        if (src.name, sha256_bytes(raw)) in existing:
            continue
        to_copy.append((src, raw))

    if not to_copy:
        return []

    ts_folder = now_folder_ts()
    dst_dir = bronze_root / ts_folder
    if dst_dir.exists():
        raise FileExistsError(f"DQ-13 Bronze 資料夾已存在，不可覆寫：{dst_dir}")
    dst_dir.mkdir(parents=True, exist_ok=False)

    copied: list[Path] = []
    for src, raw in to_copy:
        dst = dst_dir / src.name
        dst.write_bytes(raw)
        copied.append(dst)
    return copied
