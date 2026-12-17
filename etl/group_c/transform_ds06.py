r"""C 組：DS06 颱風警報快照 Transform。

輸入：etl\data\meta\source_documents_DS06.csv 內歷來所有已登記快照
輸出：
  - etl\data\silver\typhoon_warning_snapshots.csv（依 schema.sql，16 欄，UTF-8 with BOM）
  - etl\data\meta\etl_runs_DS06.csv（新增一列）

執行（在 repo 根目錄）：python etl\group_c\transform_ds06.py
"""
from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import (  # noqa: E402
    DATA_DIR,
    META_DIR,
    SILVER_DIR,
    TAIPEI_TZ,
    append_etl_run,
    get_operator,
    new_run_id,
    now_iso,
    read_csv_rows,
    write_csv_rows,
)

SOURCE_KEY = "DS06"

OUTPUT_FIELDS = [
    "info_seq",
    "snapshot_at",
    "event",
    "category",
    "urgency",
    "severity",
    "certainty",
    "event_code",
    "effective",
    "onset",
    "expires",
    "sender_name",
    "headline",
    "typhoon_name",
    "description_text",
    "ingested_at",
]


def _clean_str(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, str):
        return val.strip()
    return str(val).strip()


def _normalize_timestamptz(val: Any) -> str:
    s = _clean_str(val)
    if not s:
        return ""
    try:
        parsed = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=TAIPEI_TZ)
        return parsed.isoformat()
    except ValueError:
        return s


def _extract_event_code(val: Any) -> str:
    if isinstance(val, dict):
        return _clean_str(val.get("value"))
    if isinstance(val, list):
        parts = [_extract_event_code(item) for item in val]
        return "; ".join(p for p in parts if p)
    return _clean_str(val)


def _extract_typhoon_name(obj: Any) -> str:
    """在公報物件內遞迴尋找 cwa_typhoon_name 或 typhoon_name。"""
    if isinstance(obj, dict):
        for key in ("cwa_typhoon_name", "typhoon_name"):
            if key in obj and _clean_str(obj[key]):
                return _clean_str(obj[key])
        # CAP parameter 常見結構：{"valueName": "cwa_typhoon_name", "value": "..."}
        vn = _clean_str(obj.get("valueName")).lower()
        if vn in ("cwa_typhoon_name", "typhoon_name") and _clean_str(obj.get("value")):
            return _clean_str(obj.get("value"))
        for v in obj.values():
            found = _extract_typhoon_name(v)
            if found:
                return found
    elif isinstance(obj, list):
        for item in obj:
            found = _extract_typhoon_name(item)
            if found:
                return found
    return ""


def _extract_description_text(desc: Any) -> str:
    if desc is None:
        return ""
    if isinstance(desc, str):
        return desc.strip()
    if isinstance(desc, dict):
        sections = desc.get("section")
        if sections is None:
            return _clean_str(desc.get("value") or desc.get("#text"))
        if isinstance(sections, dict):
            sections = [sections]
        if isinstance(sections, list):
            lines: list[str] = []
            for sec in sections:
                if isinstance(sec, dict):
                    title = _clean_str(sec.get("title") or sec.get("@title"))
                    value = _clean_str(sec.get("value") or sec.get("#text"))
                    if title and value:
                        lines.append(f"{title}：{value}")
                    elif value:
                        lines.append(value)
                    elif title:
                        lines.append(title)
                elif isinstance(sec, str) and sec.strip():
                    lines.append(sec.strip())
            return "\n".join(lines)
    if isinstance(desc, list):
        lines = [_extract_description_text(item) for item in desc]
        return "\n".join(line for line in lines if line)
    return _clean_str(desc)


def _find_bulletins(node: Any, out: list[dict[str, Any]]) -> None:
    """遞迴找出所有含 event 或 headline 的公報物件，不寫死 JSON 層級。"""
    if isinstance(node, dict):
        if "event" in node or "headline" in node:
            out.append(node)
            return
        for v in node.values():
            _find_bulletins(v, out)
    elif isinstance(node, list):
        for item in node:
            _find_bulletins(item, out)


def main() -> int:
    run_id = new_run_id()
    started_at = now_iso()
    operator = get_operator()
    ingested_at = now_iso()

    warnings: list[str] = []
    out_rows: list[dict[str, Any]] = []
    docs_path = META_DIR / f"source_documents_{SOURCE_KEY}.csv"

    try:
        docs = read_csv_rows(docs_path)
        for doc in docs:
            doc_id = doc["source_document_id"]
            rel_path = doc["file_path"]
            snapshot_at = doc["retrieved_at"]
            bronze_path = DATA_DIR / rel_path.replace("\\", "/")

            if not bronze_path.exists():
                warnings.append(f"{doc_id}: 找不到原始檔 {rel_path}")
                continue

            try:
                payload = json.loads(bronze_path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                warnings.append(f"{doc_id}: JSON 解析失敗（{exc}）")
                continue

            success = payload.get("success")
            if str(success).lower() != "true":
                warnings.append(f"{doc_id}: success={success!r} 非 true，略過")
                continue

            records = payload.get("records")
            bulletins: list[dict[str, Any]] = []
            if records is not None:
                _find_bulletins(records, bulletins)

            for seq, info in enumerate(bulletins, start=1):
                out_rows.append(
                    {
                        "info_seq": seq,
                        "snapshot_at": snapshot_at,
                        "event": _clean_str(info.get("event")),
                        "category": _clean_str(info.get("category")),
                        "urgency": _clean_str(info.get("urgency")),
                        "severity": _clean_str(info.get("severity")),
                        "certainty": _clean_str(info.get("certainty")),
                        "event_code": _extract_event_code(info.get("eventCode")),
                        "effective": _normalize_timestamptz(info.get("effective")),
                        "onset": _normalize_timestamptz(info.get("onset")),
                        "expires": _normalize_timestamptz(info.get("expires")),
                        "sender_name": _clean_str(info.get("senderName")),
                        "headline": _clean_str(info.get("headline")),
                        "typhoon_name": _extract_typhoon_name(info),
                        "description_text": _extract_description_text(info.get("description")),
                        "ingested_at": ingested_at,
                    }
                )

        out_path = SILVER_DIR / "typhoon_warning_snapshots.csv"
        written = write_csv_rows(out_path, OUTPUT_FIELDS, out_rows)
        status = "PARTIAL" if warnings else "SUCCESS"

        append_etl_run(
            SOURCE_KEY,
            {
                "run_id": run_id,
                "source_key": SOURCE_KEY,
                "step": "transform",
                "started_at": started_at,
                "ended_at": now_iso(),
                "status": status,
                "rows_in": len(docs),
                "rows_out": written,
                "rows_quarantine": 0,
                "error_summary": "; ".join(warnings),
                "operator": operator,
            },
        )
        print(f"[DS06 Transform] 完成：讀取 {len(docs)} 份快照，輸出 {written} 筆公報至 {out_path.relative_to(DATA_DIR)}")
        if warnings:
            for w in warnings:
                print(f"  WARN: {w}")
        return 0

    except Exception as exc:
        append_etl_run(
            SOURCE_KEY,
            {
                "run_id": run_id,
                "source_key": SOURCE_KEY,
                "step": "transform",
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
