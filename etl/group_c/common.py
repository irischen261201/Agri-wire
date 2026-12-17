"""C 組共用工具：路徑、時間格式、Bronze 存證、source_documents 與 etl_runs 紀錄。"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import os
import secrets
from pathlib import Path
from typing import Iterable

from dotenv import load_dotenv

REPO = Path(__file__).resolve().parents[2]
ETL_DIR = REPO / "etl"
ENV_PATH = ETL_DIR / ".env"
DATA_DIR = ETL_DIR / "data"
INBOX_DIR = DATA_DIR / "inbox"
BRONZE_DIR = DATA_DIR / "bronze"
META_DIR = DATA_DIR / "meta"
SILVER_DIR = DATA_DIR / "silver"
QUARANTINE_DIR = DATA_DIR / "quarantine"
SPEC_CONFIG_DIR = REPO / "spec" / "config"

TAIPEI_TZ = dt.timezone(dt.timedelta(hours=8))

SOURCE_DOCUMENTS_FIELDS = [
    "source_document_id",
    "source_key",
    "run_id",
    "url",
    "file_path",
    "content_hash",
    "bytes",
    "retrieved_at",
    "published_at",
    "data_mode",
]

ETL_RUNS_FIELDS = [
    "run_id",
    "source_key",
    "step",
    "started_at",
    "ended_at",
    "status",
    "rows_in",
    "rows_out",
    "rows_quarantine",
    "error_summary",
    "operator",
]

QUARANTINE_FIELDS = [
    "table_name",
    "record_pk",
    "reason",
    "reason_detail",
    "source_document_id",
    "run_id",
    "raw_json",
    "quarantined_at",
]


def load_env() -> None:
    """載入 etl/.env（若存在），不覆蓋既有系統環境變數。"""
    if ENV_PATH.exists():
        load_dotenv(ENV_PATH, override=False)


def now_taipei() -> dt.datetime:
    return dt.datetime.now(TAIPEI_TZ).replace(microsecond=0)


def now_iso() -> str:
    return now_taipei().isoformat()


def new_run_id() -> str:
    ts = now_taipei().strftime("%Y%m%dT%H%M%S")
    suffix = secrets.token_hex(3)
    return f"{ts}-{suffix}"


def get_operator() -> str:
    return os.environ.get("USERNAME") or os.environ.get("USER") or ""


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


def append_csv_row(path: Path, fieldnames: list[str], row: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not path.exists() or path.stat().st_size == 0
    encoding = "utf-8-sig" if write_header else "utf-8"
    with path.open("a", encoding=encoding, newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        writer.writerow(row)


def append_source_document(source_key: str, row: dict) -> None:
    path = META_DIR / f"source_documents_{source_key}.csv"
    append_csv_row(path, SOURCE_DOCUMENTS_FIELDS, row)


def append_etl_run(source_key: str, row: dict) -> None:
    path = META_DIR / f"etl_runs_{source_key}.csv"
    append_csv_row(path, ETL_RUNS_FIELDS, row)
