"""共用工具：路徑、Bronze 原始檔存證（meta/source_documents_<來源>.csv）、執行紀錄（meta/etl_runs_<來源>.csv）。

三組都會 import 這個檔，請不要各自修改；要改請先在群組討論。
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import os
import re
import traceback
import uuid
from pathlib import Path

# ---------- 路徑 ----------
ETL_ROOT = Path(__file__).resolve().parents[1]          # etl/
DATA_DIR = Path(os.environ.get("AGRI_DATA_DIR", ETL_ROOT / "data"))
BRONZE_DIR = DATA_DIR / "bronze"        # 原始檔（不可覆寫）
SILVER_DIR = DATA_DIR / "silver"        # 清洗後 CSV
QUARANTINE_DIR = DATA_DIR / "quarantine"  # 沒通過 DQ 的資料與原因
META_DIR = DATA_DIR / "meta"            # source_documents_*.csv、etl_runs_*.csv
CONFIG_DIR = ETL_ROOT / "config"

for _d in (BRONZE_DIR, SILVER_DIR, QUARANTINE_DIR, META_DIR):
    _d.mkdir(parents=True, exist_ok=True)

TZ_TAIPEI = dt.timezone(dt.timedelta(hours=8))
MVP_START = dt.date(2024, 1, 1)          # 使用者決定：清洗後只留 113/1/1 以後


def now_iso() -> str:
    return dt.datetime.now(TZ_TAIPEI).isoformat(timespec="seconds")


# ---------- 讀 .env（不需要裝 python-dotenv） ----------
def load_env(name: str) -> str:
    """先找環境變數，再找 etl/.env。金鑰只在記憶體中使用，絕不寫進任何檔案。"""
    if os.environ.get(name):
        return os.environ[name]
    env_file = ETL_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8-sig").splitlines():
            m = re.match(rf"\s*{name}\s*=\s*(\S+)", line)
            if m:
                return m.group(1).strip().strip('"').strip("'")
    raise SystemExit(f"找不到 {name}：請在 etl/.env 加一行 {name}=你的金鑰")


# ---------- CSV 工具 ----------
def append_csv(path: Path, fieldnames: list[str], row: dict) -> None:
    new = not path.exists()
    with path.open("a", encoding="utf-8-sig" if new else "utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        if new:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in fieldnames})


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


# ---------- Bronze：source_documents ----------
# 每個來源各自一個檔（source_documents_DS01.csv…），三組在不同電腦跑也不會互相覆蓋，
# 最後把三組的 data\ 資料夾合併即可。
def source_doc_csv(source_key: str) -> Path:
    return META_DIR / f"source_documents_{source_key}.csv"


SOURCE_DOC_FIELDS = [
    "source_document_id", "source_key", "run_id", "url", "file_path",
    "content_hash", "bytes", "retrieved_at", "published_at",
    "parser_version", "data_mode",
]


# SRS 02 資料模式；DEMO 是 synthetic_demo，不可推播（DQ-14）
DATA_MODES = ("verified_live", "manual_verified", "historical_replay", "synthetic_demo")

_DOC_SEQ: dict[tuple[str, str], int] = {}


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def save_bronze(*, run_id: str, source_key: str, file_name: str, content: bytes,
                url: str, retrieved_at: str, parser_version: str,
                published_at: str = "", secret: str | None = None,
                data_mode: str = "verified_live") -> dict:
    """把原始回應原封不動存成檔案，並登記到 meta/source_documents_<來源>.csv。

    - 檔案路徑：data/bronze/<source_key>/<run_id>/<file_name>
    - 已存在的檔案不覆寫（DQ-13 來源追溯）。
    - secret：若提供，會確認原始檔與 URL 中都沒有金鑰。
    - published_at：官方沒有給就留空，不可用取得時間代替（DQ-12）。
    - data_mode：SRS 的四種資料模式之一。API 抓的（DS01、DS02、DS06、DS09）用 verified_live；
      人工匯入的（GA30、DS05 抄錄、CODiS）由 register_inbox 傳 manual_verified（2026-12-15 使用者決定）。
    """
    if data_mode not in DATA_MODES:
        raise ValueError(f"data_mode 必須是 {DATA_MODES} 之一，收到 {data_mode!r}")
    if secret:
        assert secret.encode() not in content, "原始檔含金鑰，停止"
        url = url.replace(secret, "***")
    folder = BRONZE_DIR / source_key / run_id
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / file_name
    if path.exists():
        raise FileExistsError(f"Bronze 檔已存在，不可覆寫：{path}")
    path.write_bytes(content)
    h = sha256(content)
    # 編號＝來源-run_id-流水號：同一次執行內唯一；內容相同的檔（例如兩個空回應）也各有編號
    _DOC_SEQ[(source_key, run_id)] = _DOC_SEQ.get((source_key, run_id), 0) + 1
    doc = {
        "source_document_id": f"{source_key}-{run_id}-{_DOC_SEQ[(source_key, run_id)]:04d}",
        "source_key": source_key,
        "run_id": run_id,
        "url": url,
        "file_path": str(path.relative_to(DATA_DIR)),
        "content_hash": h,
        "bytes": len(content),
        "retrieved_at": retrieved_at,
        "published_at": published_at,
        "parser_version": parser_version,
        "data_mode": data_mode,
    }
    append_csv(source_doc_csv(source_key), SOURCE_DOC_FIELDS, doc)
    return doc


def documents_of_run(source_key: str, run_id: str | None = None,
                     all_runs: bool = False) -> tuple[str, list[dict]]:
    """取出某次 Extract 的所有原始檔紀錄。run_id 省略時取該來源最新一次。

    all_runs=True：取這個來源歷來登記的全部檔案（GA30 人工下載會分好幾次登記，要全部一起清洗）。
    """
    docs = read_csv(source_doc_csv(source_key))
    if not docs:
        raise SystemExit(f"source_documents_{source_key}.csv 沒有 {source_key} 的紀錄，請先跑 Extract")
    if all_runs:
        return "ALL-" + dt.datetime.now(TZ_TAIPEI).strftime("%Y%m%dT%H%M%S"), docs
    if run_id is None:
        run_id = max(docs, key=lambda d: d["retrieved_at"])["run_id"]
    return run_id, [d for d in docs if d["run_id"] == run_id]


# ---------- 執行紀錄：etl_runs ----------
ETL_RUN_FIELDS = [
    "run_id", "source_key", "step", "started_at", "ended_at", "status",
    "rows_in", "rows_out", "rows_quarantine", "error_summary", "operator",
]


class EtlRun:
    """用法：
        with EtlRun("DS01", "extract") as run:
            ... run.rows_in += n ...
    結束時自動寫一列到 meta/etl_runs_<來源>.csv。出錯時 status=FAILED，錯誤摘要不會含金鑰。
    """

    def __init__(self, source_key: str, step: str, run_id: str | None = None):
        self.source_key = source_key
        self.step = step
        self.run_id = run_id or dt.datetime.now(TZ_TAIPEI).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
        self.rows_in = self.rows_out = self.rows_quarantine = 0
        self.status = "SUCCESS"
        self.errors: list[str] = []
        self.secret: str | None = None

    def __enter__(self):
        self.started_at = now_iso()
        print(f"[{self.source_key}:{self.step}] run_id={self.run_id} 開始")
        return self

    def warn(self, msg: str) -> None:
        """記錄非致命問題；有任何 warn 時狀態會變成 PARTIAL。"""
        if self.secret:
            msg = msg.replace(self.secret, "***")
        self.errors.append(msg)
        self.status = "PARTIAL" if self.status == "SUCCESS" else self.status
        print("  警告：", msg)

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            self.status = "FAILED"
            self.errors.append("".join(traceback.format_exception_only(exc_type, exc)).strip())
        summary = " | ".join(self.errors)[:2000]
        if self.secret:
            summary = summary.replace(self.secret, "***")
        append_csv(META_DIR / f"etl_runs_{self.source_key}.csv", ETL_RUN_FIELDS, {
            "run_id": self.run_id, "source_key": self.source_key, "step": self.step,
            "started_at": self.started_at, "ended_at": now_iso(), "status": self.status,
            "rows_in": self.rows_in, "rows_out": self.rows_out,
            "rows_quarantine": self.rows_quarantine, "error_summary": summary,
            "operator": os.environ.get("USERNAME") or os.environ.get("USER", ""),
        })
        print(f"[{self.source_key}:{self.step}] 結束 status={self.status} "
              f"in={self.rows_in} out={self.rows_out} quarantine={self.rows_quarantine}")
        return False  # 錯誤照樣拋出，讓操作者看得到


# ---------- 日期 ----------
def roc_to_date(text: str) -> dt.date:
    """'113.01.05' 或 '113/01/05' → date(2024, 1, 5)。格式錯誤會拋 ValueError（DQ-01）。"""
    y, m, d = re.split(r"[./-]", text.strip())
    return dt.date(int(y) + 1911, int(m), int(d))


def date_to_roc(d: dt.date) -> str:
    return f"{d.year - 1911:03d}.{d.month:02d}.{d.day:02d}"


# ---------- 代碼對照表 ----------
def load_code_map(code_system: str) -> dict[str, list[dict]]:
    """讀 silver/product_code_maps.csv（B 組產出），回傳 {代碼: [對照列, ...]}。

    同一代碼可能有多列（不同有效期間），用 resolve_code() 依日期挑。
    """
    path = SILVER_DIR / "product_code_maps.csv"
    if not path.exists():
        raise SystemExit("找不到 silver/product_code_maps.csv，請先請 B 組跑 build_master.py")
    out: dict[str, list[dict]] = {}
    for r in read_csv(path):
        if r["code_system"] == code_system:
            out.setdefault(r["external_code"], []).append(r)
    return out


def resolve_code(code_map: dict[str, list[dict]], code: str, on: dt.date) -> tuple[dict | None, str]:
    """回傳 (對照列, 失敗原因)。白名單＋有效期間，不用品名比對（使用者決定）。"""
    rows = code_map.get(code)
    if not rows:
        return None, "code_not_in_whitelist"
    for r in rows:
        f = dt.date.fromisoformat(r["valid_from"]) if r["valid_from"] else dt.date.min
        t = dt.date.fromisoformat(r["valid_to"]) if r["valid_to"] else dt.date.max
        if f <= on <= t:
            if r["mapping_status"] != "approved":
                return None, "mapping_not_approved"          # DQ-02
            if r["series_role"] == "excluded":
                return None, "code_excluded"
            return r, ""
    return None, "outside_code_valid_period"


# ---------- 人工下載檔登記（GA30、CODiS、DS05 共用） ----------
def register_inbox(source_key: str, inbox: Path, url: str, parser_version: str,
                   suffixes: tuple[str, ...] = (".csv",)) -> None:
    """把 data/inbox/<來源>/ 裡人工下載的檔原封不動登記進 Bronze。

    - 檔名相同且內容完全相同（同 SHA-256）的檔登記過就跳過，可放心重跑
    - retrieved_at 用檔案修改時間（＝下載時間）；published_at 官方沒給，留空（DQ-12）
    """
    inbox.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in inbox.iterdir() if p.suffix.lower() in suffixes)
    if not files:
        raise SystemExit(f"{inbox} 沒有檔案，請先完成人工下載")
    known = {(Path(d["file_path"]).name, d["content_hash"]) for d in read_csv(source_doc_csv(source_key))}
    with EtlRun(source_key, "register") as run:
        for p in files:
            content = p.read_bytes()
            run.rows_in += 1
            if (p.name, sha256(content)) in known:
                print(f"  跳過（已登記過相同內容）：{p.name}")
                continue
            mtime = dt.datetime.fromtimestamp(p.stat().st_mtime, TZ_TAIPEI).isoformat(timespec="seconds")
            save_bronze(run_id=run.run_id, source_key=source_key, file_name=p.name, content=content,
                        url=url, retrieved_at=mtime, parser_version=parser_version,
                        data_mode="manual_verified")
            known.add((p.name, sha256(content)))
            run.rows_out += 1
            print(f"  已登記：{p.name}")
