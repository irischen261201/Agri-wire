r"""C 組：DS06 颱風警報快照 Extract。

端點：GET https://opendata.cwa.gov.tw/api/v1/rest/datastore/W-C0034-001?format=JSON
授權：從 etl\.env 讀取 CWA_API_KEY（備援 API_KEY），放於 HTTP Header Authorization。
輸出：etl\data\bronze\DS06\<YYYYmmddTHHMMSS>\W-C0034-001.json（原始位元組，不可覆寫）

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
    load_env,
    now_folder_ts,
    parse_folder_ts_iso,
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
    api_key = get_cwa_api_key()
    raw_bytes = fetch_snapshot(api_key)

    if api_key.encode("utf-8") in raw_bytes:
        raise RuntimeError("安全檢查失敗：原始回應內容疑似包含授權碼，已中止存檔。")

    ts_folder = now_folder_ts()
    bronze_dir = BRONZE_DIR / SOURCE_KEY / ts_folder
    bronze_path = bronze_dir / OUTPUT_FILENAME
    if bronze_dir.exists() or bronze_path.exists():
        raise FileExistsError(f"DQ-13 Bronze 資料夾已存在，不可覆寫：{bronze_dir}")

    bronze_dir.mkdir(parents=True, exist_ok=False)
    bronze_path.write_bytes(raw_bytes)

    snapshot_at = parse_folder_ts_iso(ts_folder)
    content_hash = sha256_bytes(raw_bytes)
    rel_path = bronze_path.relative_to(DATA_DIR)

    print(f"[DS06 Extract] 完成：{rel_path}（{len(raw_bytes)} bytes）")
    print(f"  snapshot_at：{snapshot_at}")
    print(f"  SHA-256：{content_hash}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
