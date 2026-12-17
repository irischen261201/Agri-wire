r"""C 組：DS06 颱風警報快照 Extract。

端點：GET https://opendata.cwa.gov.tw/api/v1/rest/datastore/W-C0034-001?format=JSON
授權：從 etl\.env 讀取 CWA_API_KEY（備援 API_KEY），放於 HTTP Header Authorization。
輸出：
  - etl\data\bronze\DS06\<run_id>\W-C0034-001.json（原始位元組，不可覆寫）
  - etl\data\meta\source_documents_DS06.csv（新增一列）
  - etl\data\meta\etl_runs_DS06.csv（新增一列）

執行（在 repo 根目錄）：python etl\group_c\extract_ds06.py
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (  # noqa: E402
    BRONZE_DIR,
    DATA_DIR,
    append_etl_run,
    append_source_document,
    get_operator,
    load_env,
    new_run_id,
    now_iso,
    sha256_bytes,
)

SOURCE_KEY = "DS06"
ENDPOINT_URL = "https://opendata.cwa.gov.tw/api/v1/rest/datastore/W-C0034-001?format=JSON"
OUTPUT_FILENAME = "W-C0034-001.json"
MAX_RETRIES = 3
TIMEOUT_SECONDS = 30


def get_cwa_api_key() -> str:
    load_env()
    key = (os.environ.get("CWA_API_KEY") or os.environ.get("API_KEY") or "").strip()
    if not key or key.startswith("請填入"):
        raise RuntimeError("找不到有效的 CWA_API_KEY，請確認 etl\\.env 已設定授權碼。")
    return key


def fetch_snapshot(api_key: str) -> bytes:
    headers = {"Authorization": api_key}
    last_err: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(ENDPOINT_URL, headers=headers, timeout=TIMEOUT_SECONDS)
        except requests.RequestException as exc:
            last_err = exc
            if attempt < MAX_RETRIES:
                time.sleep(2 ** (attempt - 1))
                continue
            raise RuntimeError(f"連線氣象署 API 失敗（重試 {MAX_RETRIES} 次）：{type(exc).__name__}") from exc

        if resp.status_code in (401, 403):
            raise PermissionError(f"氣象署 API 拒絕存取（HTTP {resp.status_code}），請檢查 CWA_API_KEY 是否有效。")
        if resp.status_code == 429 or 500 <= resp.status_code < 600:
            last_err = RuntimeError(f"HTTP {resp.status_code}")
            if attempt < MAX_RETRIES:
                time.sleep(2 ** (attempt - 1))
                continue
            raise RuntimeError(f"氣象署 API 回傳 HTTP {resp.status_code}（已重試 {MAX_RETRIES} 次）。")
        resp.raise_for_status()
        return resp.content

    raise RuntimeError(f"氣象署 API 抓取失敗：{last_err}")


def main() -> int:
    run_id = new_run_id()
    started_at = now_iso()
    operator = get_operator()

    try:
        api_key = get_cwa_api_key()
        raw_bytes = fetch_snapshot(api_key)

        if api_key.encode("utf-8") in raw_bytes:
            raise RuntimeError("安全檢查失敗：原始回應內容疑似包含授權碼，已中止存檔。")

        bronze_dir = BRONZE_DIR / SOURCE_KEY / run_id
        bronze_path = bronze_dir / OUTPUT_FILENAME
        if bronze_path.exists():
            raise FileExistsError(f"DQ-13 Bronze 檔案已存在，不可覆寫：{bronze_path}")

        bronze_dir.mkdir(parents=True, exist_ok=True)
        bronze_path.write_bytes(raw_bytes)

        retrieved_at = now_iso()
        content_hash = sha256_bytes(raw_bytes)
        rel_path = str(bronze_path.relative_to(DATA_DIR))
        source_document_id = f"{SOURCE_KEY}-{run_id}-0001"

        append_source_document(
            SOURCE_KEY,
            {
                "source_document_id": source_document_id,
                "source_key": SOURCE_KEY,
                "run_id": run_id,
                "url": ENDPOINT_URL,
                "file_path": rel_path,
                "content_hash": content_hash,
                "bytes": len(raw_bytes),
                "retrieved_at": retrieved_at,
                "published_at": "",
                "data_mode": "verified_live",
            },
        )
        append_etl_run(
            SOURCE_KEY,
            {
                "run_id": run_id,
                "source_key": SOURCE_KEY,
                "step": "extract",
                "started_at": started_at,
                "ended_at": now_iso(),
                "status": "SUCCESS",
                "rows_in": 1,
                "rows_out": 1,
                "rows_quarantine": 0,
                "error_summary": "",
                "operator": operator,
            },
        )
        print(f"[DS06 Extract] 完成：{source_document_id}")
        print(f"  檔案：{rel_path}（{len(raw_bytes)} bytes）")
        print(f"  SHA-256：{content_hash}")
        print(f"  snapshot_at：{retrieved_at}")
        return 0

    except PermissionError as exc:
        append_etl_run(
            SOURCE_KEY,
            {
                "run_id": run_id,
                "source_key": SOURCE_KEY,
                "step": "extract",
                "started_at": started_at,
                "ended_at": now_iso(),
                "status": "BLOCKED",
                "rows_in": 0,
                "rows_out": 0,
                "rows_quarantine": 0,
                "error_summary": str(exc),
                "operator": operator,
            },
        )
        raise
    except Exception as exc:
        append_etl_run(
            SOURCE_KEY,
            {
                "run_id": run_id,
                "source_key": SOURCE_KEY,
                "step": "extract",
                "started_at": started_at,
                "ended_at": now_iso(),
                "status": "FAILED",
                "rows_in": 0,
                "rows_out": 0,
                "rows_quarantine": 0,
                "error_summary": str(exc),
                "operator": operator,
            },
        )
        raise


if __name__ == "__main__":
    raise SystemExit(main())
