"""C 組 步驟 C8：把歷次 DS06 快照（JSON）整理成 data/silver/typhoon_warning_snapshots.csv

每次快照裡的每一則公報（records 內含 event 欄位的物件）一列；沒有公報的快照不產生列，
但 etl_runs 會留下「這次快照沒有警報」的紀錄。
歷史警報分析一律用 DS05（typhoon_events），這張表只給「現在有沒有警報」的提示用。

執行：python -m pkg_c_trade.transform_typhoon_warning
"""
from __future__ import annotations

import csv
import json

from common.bronze import DATA_DIR, SILVER_DIR, EtlRun, documents_of_run, now_iso

PARSER_VERSION = "w-c0034-001-1.0"
SILVER_FIELDS = ["source_document_id", "info_seq", "snapshot_at", "event", "category",
                 "urgency", "severity", "certainty", "event_code", "effective", "onset",
                 "expires", "sender_name", "headline", "typhoon_name", "description_text",
                 "parser_version", "ingested_at"]


def find_infos(node) -> list[dict]:
    """在 records 底下找出所有公報物件（有 event 或 headline 的 dict）。
    官方 JSON 層級可能調整，所以用找的而不是寫死路徑。"""
    found = []
    if isinstance(node, dict):
        if "event" in node or "headline" in node:
            return [node]
        for v in node.values():
            found += find_infos(v)
    elif isinstance(node, list):
        for v in node:
            found += find_infos(v)
    return found


def first_key(node, names: tuple[str, ...]) -> str:
    """遞迴找第一個出現的欄位值（颱風名稱的位置官方沒有固定）。"""
    if isinstance(node, dict):
        for n in names:
            if n in node and isinstance(node[n], (str, int, float)):
                return str(node[n])
        for v in node.values():
            r = first_key(v, names)
            if r:
                return r
    elif isinstance(node, list):
        for v in node:
            r = first_key(v, names)
            if r:
                return r
    return ""


def description_text(info: dict) -> str:
    d = info.get("description")
    if isinstance(d, str):
        return d
    secs = d.get("section", []) if isinstance(d, dict) else []
    if isinstance(secs, dict):
        secs = [secs]
    return "\n".join(f"{s.get('title', '')}：{s.get('value', s.get('$', ''))}" for s in secs if isinstance(s, dict))


def main() -> None:
    _, docs = documents_of_run("DS06", all_runs=True)
    rows = []
    ingested = now_iso()
    with EtlRun("DS06", "transform") as run:
        for d in sorted(docs, key=lambda x: x["retrieved_at"]):
            run.rows_in += 1
            data = json.loads((DATA_DIR / d["file_path"]).read_bytes().decode("utf-8-sig"))
            if str(data.get("success")).lower() != "true":
                run.warn(f"{d['file_path']} success 不是 true，略過")
                continue
            infos = find_infos(data.get("records", {}))
            if not infos:
                print(f"  {d['retrieved_at']}：當下沒有颱風警報")
            for i, info in enumerate(infos, start=1):
                code = info.get("eventCode")
                code = code.get("value", "") if isinstance(code, dict) else (code or "")
                rows.append({
                    "source_document_id": d["source_document_id"], "info_seq": i,
                    "snapshot_at": d["retrieved_at"],
                    "event": info.get("event", ""), "category": info.get("category", ""),
                    "urgency": info.get("urgency", ""), "severity": info.get("severity", ""),
                    "certainty": info.get("certainty", ""), "event_code": code,
                    "effective": info.get("effective", ""), "onset": info.get("onset", ""),
                    "expires": info.get("expires", ""), "sender_name": info.get("senderName", ""),
                    "headline": info.get("headline", ""),
                    "typhoon_name": first_key(info, ("cwa_typhoon_name", "typhoon_name", "typhoonName")),
                    "description_text": description_text(info),
                    "parser_version": PARSER_VERSION, "ingested_at": ingested,
                })
        with (SILVER_DIR / "typhoon_warning_snapshots.csv").open("w", encoding="utf-8-sig", newline="") as f:
            w = csv.DictWriter(f, fieldnames=SILVER_FIELDS)
            w.writeheader()
            w.writerows(rows)
        run.rows_out = len(rows)


if __name__ == "__main__":
    main()
