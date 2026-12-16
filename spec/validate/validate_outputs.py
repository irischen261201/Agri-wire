"""Agri-Wire MVP ETL 驗收腳本（給負責人與組員用；只讀檔，不改任何東西）

檢查組員產出的 data\\silver\\*.csv（以及 data\\meta\\ 的紀錄檔）是否符合規格：
  1. 欄位：和 schema.sql 的欄位集合完全一致（多一欄、少一欄都算錯）
  2. 型態：DATE、TIMESTAMPTZ、NUMERIC(p,s)、整數、BOOLEAN(true/false)、VARCHAR(n) 長度
  3. NOT NULL、CHECK（IN 清單、BETWEEN、>= 0、> 0）、主鍵不重複、外鍵存在
  4. 業務規則：2024-01-01 以後、代碼白名單＋有效期間、代表規格／國產合計旗標、
     供苗自算百分比與 dq_flag、氣象特殊符號、颱風只有海警不納入分析……
  5. 筆數與完整度（例如每個測站 2024-01 起每天一列）
  5b. 隔離檔：有交 silver 的表一定要有 quarantine\\<表名>_quarantine.csv（可以只有標題列），
      欄位固定 8 欄，每列追得回 source_documents 與 etl_runs
  6. 可選：--reference 指向負責人用解答 zip 跑出的 silver 資料夾，逐表比對主鍵與數值

用法（在 spec-pack 資料夾下）：
  python validate/validate_outputs.py --data 你的\\etl\\data
  python validate/validate_outputs.py --data 你的\\etl\\data --tables market_prices market_closures
  python validate/validate_outputs.py --data 組員\\data --reference 解答\\data\\silver --report 驗收報告.md

結果：ERROR 代表不合格（結束碼 1）；WARN 代表請人工看一下；全部 OK 結束碼 0。
只需要 Python 3.10 以上，不用安裝任何套件。
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import re
import sys
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path

HERE = Path(__file__).resolve().parent
SPEC = HERE.parent
MVP_START = dt.date(2024, 1, 1)
MVP_END = dt.date(2026, 11, 30)      # 2026-12-16 決定：所有來源固定截止 2026-11-30
CLOSURE_DAYS = 219                   # 2024-01-01～2026-11-30 的休市日（12/16 依 data.taipei 官方檔計算）
TRACE_COLS = {"source_document_id", "ingested_at"}

# 每組負責的表（--group 用）
GROUPS = {
    "A": ["market_prices", "market_closures"],
    "B": ["products", "markets", "product_code_maps", "seedling_reports",
          "weather_stations", "weather_station_products", "weather_daily"],
    "C": ["monthly_imports", "countries", "typhoon_events", "typhoon_warning_snapshots"],
}
# 由種子檔建立的主資料表（沒有 source_documents、不交隔離檔）
MASTER_TABLES = {"products", "markets", "product_code_maps", "weather_stations", "weather_station_products"}
META_TABLES = {"source_documents": "source_documents_*.csv", "etl_runs": "etl_runs_*.csv"}
# 由 Transform 產生、一定要交隔離檔的表（沒有隔離資料也要交只有標題列的空檔）
QUARANTINE_TABLES = ["market_prices", "market_closures", "seedling_reports", "weather_daily",
                     "monthly_imports", "typhoon_events"]
QUARANTINE_FIELDS = ["table_name", "record_pk", "reason", "reason_detail", "source_document_id",
                     "run_id", "raw_json", "quarantined_at"]


# ---------------------------------------------------------------- schema.sql 解析
class Col:
    def __init__(self, name, typ, not_null, checks, ref):
        self.name, self.typ, self.not_null, self.checks, self.ref = name, typ, not_null, checks, ref


def parse_schema(path: Path) -> dict[str, dict]:
    text = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
    tables = {}
    for m in re.finditer(r"CREATE TABLE IF NOT EXISTS (\w+)\s*\((.*?)\n\);", text, re.S):
        name, body = m.group(1), m.group(2)
        cols, pk, table_checks = {}, [], []
        # 依「頂層逗號」切開
        parts, depth, buf = [], 0, ""
        for ch in body:
            depth += ch == "("
            depth -= ch == ")"
            if ch == "," and depth == 0:
                parts.append(buf.strip()); buf = ""
            else:
                buf += ch
        parts.append(buf.strip())
        for p in parts:
            p = " ".join(p.split())
            if not p:
                continue
            up = p.upper()
            if up.startswith("PRIMARY KEY"):
                pk = [c.strip() for c in re.search(r"\((.*)\)", p).group(1).split(",")]
            elif up.startswith(("UNIQUE", "CHECK", "CONSTRAINT", "FOREIGN KEY")):
                if up.startswith("CHECK"):
                    table_checks.append(p)
            else:
                cname, rest = p.split(" ", 1)
                typ = re.match(r"(\w+(?:\s*\([\d,\s]+\))?)", rest).group(1).replace(" ", "").upper()
                not_null = "NOT NULL" in rest.upper() or "PRIMARY KEY" in rest.upper()
                if "PRIMARY KEY" in rest.upper():
                    pk = [cname]
                checks = re.findall(r"CHECK\s*\((.*)\)", rest)
                ref = re.search(r"REFERENCES (\w+)(?:\s*\((\w+)\))?", rest)
                cols[cname] = Col(cname, typ, not_null, checks,
                                  (ref.group(1), ref.group(2)) if ref else None)
        tables[name] = {"cols": cols, "pk": pk, "checks": table_checks}
    return tables


# ---------------------------------------------------------------- 回報
class Report:
    def __init__(self):
        self.lines: list[str] = []
        self.errors = self.warns = 0

    def _add(self, level, table, msg, examples=None):
        ex = ""
        if examples:
            ex = "；例：" + " | ".join(str(e) for e in examples[:3])
        self.lines.append(f"[{level}] {table}: {msg}{ex}")
        print(self.lines[-1])

    def error(self, t, m, ex=None):
        self.errors += 1; self._add("ERROR", t, m, ex)

    def warn(self, t, m, ex=None):
        self.warns += 1; self._add("WARN", t, m, ex)

    def ok(self, t, m):
        self._add("OK", t, m)


# ---------------------------------------------------------------- 型態
def parse_value(typ: str, v: str):
    """回傳 (值, 錯誤訊息)。空字串＝NULL。"""
    if v == "":
        return None, ""
    try:
        if typ == "DATE":
            return dt.date.fromisoformat(v), ""
        if typ == "TIMESTAMPTZ":
            x = dt.datetime.fromisoformat(v)
            if x.tzinfo is None:
                return None, "時間要帶時區（例如 +08:00）"
            return x, ""
        if typ in ("INTEGER", "BIGINT", "SMALLINT"):
            if not re.fullmatch(r"-?\d+", v):
                return None, "不是整數"
            return int(v), ""
        if typ == "BOOLEAN":
            if v not in ("true", "false"):
                return None, "BOOLEAN 只能寫 true 或 false"
            return v == "true", ""
        m = re.fullmatch(r"NUMERIC\((\d+),(\d+)\)", typ)
        if m:
            p, s = int(m.group(1)), int(m.group(2))
            d = Decimal(v)
            if not d.is_finite():
                return None, "不是數字"
            exp = -d.as_tuple().exponent if d.as_tuple().exponent < 0 else 0
            if exp > s:
                return None, f"小數超過 {s} 位"
            if len(str(abs(d.quantize(Decimal(1)))).lstrip("0")) > p - s:
                return None, f"整數位超過 {p - s} 位"
            return d, ""
        m = re.fullmatch(r"(VAR)?CHAR\((\d+)\)", typ)
        if m:
            if len(v) > int(m.group(2)):
                return None, f"長度超過 {m.group(2)}"
            if not m.group(1) and len(v) != int(m.group(2)):
                return None, f"長度必須剛好 {m.group(2)}"
            return v, ""
        return v, ""     # TEXT 等
    except (ValueError, InvalidOperation):
        return None, f"不是 {typ}"


def eval_check(check: str, row: dict) -> bool | None:
    """只處理 schema.sql 會用到的幾種 CHECK；看不懂的回傳 None（略過）。"""
    c = " ".join(check.split())
    m = re.fullmatch(r"(\w+) IN \((.*)\)", c)
    if m:
        v = row.get(m.group(1))
        return v is None or str(v).lower() in [x.strip().strip("'").lower() for x in m.group(2).split(",")]
    m = re.fullmatch(r"(\w+) BETWEEN (-?[\d.]+) AND (-?[\d.]+)", c)
    if m:
        v = row.get(m.group(1))
        return v is None or Decimal(m.group(2)) <= Decimal(v) <= Decimal(m.group(3))
    m = re.fullmatch(r"(\w+) (>=|>|=) (-?[\d.]+|'\w+')", c)
    if m:
        v = row.get(m.group(1))
        if v is None:
            return True
        rhs = m.group(3)
        if rhs.startswith("'"):
            return str(v) == rhs.strip("'")
        v, rhs = Decimal(v), Decimal(rhs)
        return v >= rhs if m.group(2) == ">=" else v > rhs if m.group(2) == ">" else v == rhs
    return None


# ---------------------------------------------------------------- 讀 CSV
def read_csv(path: Path) -> tuple[list[str], list[dict]]:
    with path.open(encoding="utf-8-sig", newline="") as f:
        r = csv.DictReader(f)
        return list(r.fieldnames or []), list(r)


def load_table(data: Path, name: str) -> tuple[list[str], list[dict], str] | None:
    if name in META_TABLES:
        files = sorted((data / "meta").glob(META_TABLES[name]))
        if not files:
            return None
        header, rows = None, []
        for f in files:
            h, rs = read_csv(f)
            header = header or h
            rows += rs
        return header, rows, ", ".join(f.name for f in files)
    p = data / "silver" / f"{name}.csv"
    if not p.exists():
        return None
    raw = p.read_bytes()
    h, rows = read_csv(p)
    note = "" if raw.startswith(b"\xef\xbb\xbf") else "（建議存成 UTF-8 with BOM，Excel 開才不會亂碼）"
    return h, rows, p.name + note


# ---------------------------------------------------------------- 主檢查
def check_table(rep: Report, name: str, spec: dict, header: list[str], rows: list[dict]) -> list[dict]:
    cols = spec["cols"]
    missing = [c for c in cols if c not in header]
    extra = [c for c in header if c not in cols]
    if missing:
        rep.error(name, f"缺欄位 {missing}")
    if extra:
        rep.error(name, f"多出規格沒有的欄位 {extra}")
    typed, bad_type, bad_null, bad_check = [], defaultdict(list), defaultdict(list), defaultdict(list)
    for i, r in enumerate(rows, start=2):
        t = {}
        for c in cols.values():
            if c.name not in r:
                continue
            v, err = parse_value(c.typ, (r[c.name] or "").strip())
            if err:
                bad_type[c.name].append(f"第{i}列 {r[c.name]!r} {err}")
            if v is None and not err and c.not_null:
                bad_null[c.name].append(f"第{i}列")
            t[c.name] = v
        for c in cols.values():
            for ck in c.checks:
                if eval_check(ck, t) is False:
                    bad_check[ck].append(f"第{i}列 {c.name}={t.get(c.name)}")
        for ck in spec["checks"]:
            inner = re.search(r"CHECK\s*\((.*)\)", ck).group(1)
            res = None
            m = re.fullmatch(r"(\w+) >= (\w+) AND (\w+) >= (\w+)", " ".join(inner.split()))
            if m and all(t.get(x) is not None for x in m.groups()):
                res = t[m.group(1)] >= t[m.group(2)] and t[m.group(3)] >= t[m.group(4)]
            m = re.fullmatch(r"(\w+) IS NULL OR (\w+) IS NULL OR (\w+) <= (\w+)", " ".join(inner.split()))
            if m and t.get(m.group(3)) is not None and t.get(m.group(4)) is not None:
                res = t[m.group(3)] <= t[m.group(4)]
            m = re.fullmatch(r"(\w+) = \((\w+) IS NOT NULL\)", " ".join(inner.split()))
            if m and t.get(m.group(1)) is not None:
                res = t[m.group(1)] == (t.get(m.group(2)) is not None)
            if res is False:
                bad_check[inner].append(f"第{i}列")
        t["_line"] = i
        typed.append(t)
    for c, ex in bad_type.items():
        rep.error(name, f"欄位 {c} 型態錯誤 {len(ex)} 列", ex)
    for c, ex in bad_null.items():
        rep.error(name, f"欄位 {c} 不可空白，卻有 {len(ex)} 列空白", ex)
    for c, ex in bad_check.items():
        rep.error(name, f"違反約束 {c}：{len(ex)} 列", ex)
    if spec["pk"]:
        cnt = Counter(tuple(r.get(k) for k in spec["pk"]) for r in typed)
        dup = [k for k, n in cnt.items() if n > 1]
        if dup:
            rep.error(name, f"主鍵 {spec['pk']} 重複 {len(dup)} 組", [tuple(str(x) for x in k) for k in dup])
    return typed


def check_fk(rep, name, spec, typed, loaded, schema):
    for c in spec["cols"].values():
        if not c.ref:
            continue
        pt, pc = c.ref
        pc = pc or (schema[pt]["pk"][0] if schema.get(pt, {}).get("pk") else None)
        if pt not in loaded or not pc:
            continue
        keys = {r.get(pc) for r in loaded[pt]}
        miss = sorted({str(r[c.name]) for r in typed if r.get(c.name) is not None and r[c.name] not in keys})
        if miss:
            rep.error(name, f"{c.name} 有 {len(miss)} 個值在 {pt}.{pc} 找不到（外鍵）", miss)


# ---------------------------------------------------------------- 業務規則
def code_map() -> dict[tuple[str, str], list[dict]]:
    _, rows = read_csv(SPEC / "config" / "product_code_map_seed.csv")
    m = defaultdict(list)
    for r in rows:
        m[(r["code_system"], r["external_code"])].append(r)
    return m


def resolve(cm, system, code, on: dt.date):
    for r in cm.get((system, code), []):
        f = dt.date.fromisoformat(r["valid_from"]) if r["valid_from"] else dt.date.min
        t = dt.date.fromisoformat(r["valid_to"]) if r["valid_to"] else dt.date.max
        if f <= on <= t:
            return r
    return None


def min_date(rep, name, typed, col):
    """日期要在 2024-01-01～2026-11-30（MVP 固定範圍）。"""
    def d(v):
        return v.date() if isinstance(v, dt.datetime) else v
    early = [f"第{r['_line']}列 {r[col]}" for r in typed if r.get(col) is not None and d(r[col]) < MVP_START]
    late = [f"第{r['_line']}列 {r[col]}" for r in typed if r.get(col) is not None and d(r[col]) > MVP_END]
    if early:
        rep.error(name, f"{col} 早於 2024-01-01 的有 {len(early)} 列（規格：只留 113/1 以後）", early)
    if late:
        rep.error(name, f"{col} 晚於 2026-11-30 的有 {len(late)} 列（規格：固定截止 115/11/30）", late)


def check_codes(rep, name, typed, cm, system, code_col, date_col, flags=()):
    bad, wrong = [], []
    for r in typed:
        d = r.get(date_col)
        d = d.date() if isinstance(d, dt.datetime) else d
        if d is None or r.get(code_col) is None:
            continue
        m = resolve(cm, system, r[code_col], d)
        if m is None or m["mapping_status"] != "approved" or m["series_role"] == "excluded":
            bad.append(f"第{r['_line']}列 {r[code_col]} @ {d}")
            continue
        if r.get("product_id") != m["product_id"]:
            wrong.append(f"第{r['_line']}列 {r[code_col]} 應為 {m['product_id']}")
        for col, seed in flags:
            want = {"Y": True, "N": False}.get(m[seed], m[seed])
            if col in r and r[col] != want:
                wrong.append(f"第{r['_line']}列 {r[code_col]} {col}={r[col]} 應為 {want}")
    if bad:
        rep.error(name, f"{len(bad)} 列的代碼不在白名單、未核准、已排除或不在有效期間（應進隔離區）", bad)
    if wrong:
        rep.error(name, f"{len(wrong)} 列的商品或旗標和代碼對照表不一致", wrong)


def business_rules(rep: Report, loaded: dict[str, list[dict]], cm, end_month: str):
    t = loaded
    if "market_prices" in t:
        rows = t["market_prices"]
        min_date(rep, "market_prices", rows, "trade_date")
        check_codes(rep, "market_prices", rows, cm, "MOA_MARKET", "crop_code", "trade_date",
                    [("in_domestic_total", "in_domestic_total"), ("is_benchmark", "is_benchmark"),
                     ("series_role", "series_role"), ("origin", "origin")])
        roc = [f"第{r['_line']}列" for r in rows if r.get("trade_date") and r.get("roc_date") !=
               f"{r['trade_date'].year - 1911:03d}.{r['trade_date'].month:02d}.{r['trade_date'].day:02d}"]
        if roc:
            rep.error("market_prices", f"roc_date 和 trade_date 對不上 {len(roc)} 列", roc)
        codes = Counter(r["crop_code"] for r in rows)
        expected = {k[1] for k, v in cm.items() if k[0] == "MOA_MARKET"
                    and any(x["series_role"] != "excluded" for x in v)}
        never = sorted(expected - set(codes))
        if never:
            rep.warn("market_prices", f"白名單中有 {len(never)} 個代碼完全沒有資料（可能真的沒交易，請確認有抓）", never)
        rep.ok("market_prices", f"{len(rows)} 列，{len(codes)} 個代碼，"
               f"{min((r['trade_date'] for r in rows), default='-')} 到 {max((r['trade_date'] for r in rows), default='-')}")
    if "market_closures" in t:
        rows = t["market_closures"]
        min_date(rep, "market_closures", rows, "closure_date")
        by = Counter(r["market_code"] for r in rows)
        if by.get("109") != by.get("104"):
            rep.error("market_closures", f"臺北一、臺北二休市天數應相同（同一份休市表），實際 {dict(by)}")
        if "market_prices" in t:
            traded = {(r["trade_date"], r["market_code"]) for r in t["market_prices"]}
            clash = [f"{r['closure_date']} {r['market_code']}" for r in rows
                     if (r["closure_date"], r["market_code"]) in traded]
            if clash:
                rep.warn("market_closures", f"休市日卻有交易 {len(clash)} 天", clash)
        (rep.ok if by.get("109") == CLOSURE_DAYS else rep.warn)(
            "market_closures", f"每市場 {by.get('109', 0)} 個休市日（2024-01-01～2026-11-30 應為 {CLOSURE_DAYS} 天）")
    if "seedling_reports" in t:
        rows = t["seedling_reports"]
        min_date(rep, "seedling_reports", rows, "period_start")
        for r in rows:
            r.setdefault("product_id", None)
        bad_calc, bad_flag, bad_k = [], [], []
        for r in rows:
            if r.get("seedling_count") is not None and r.get("seedling_count_k_raw") is not None \
                    and Decimal(r["seedling_count"]) != r["seedling_count_k_raw"] * 1000:
                bad_k.append(f"第{r['_line']}列")
            avg, cnt = r.get("avg_3yr_count"), r.get("seedling_count")
            if avg:
                calc = ((Decimal(cnt) - avg) / avg * 100).quantize(Decimal("0.01"))
                if r.get("comparison_pct_calc") != calc:
                    bad_calc.append(f"第{r['_line']}列 {r.get('comparison_pct_calc')} 應為 {calc}")
                off = r.get("comparison_pct")
                mismatch = off is not None and abs(calc - off) > 1
                if mismatch != bool(r.get("dq_flag")):
                    bad_flag.append(f"第{r['_line']}列 官方 {off} 自算 {calc} dq_flag={r.get('dq_flag')!r}")
            elif r.get("comparison_pct") is not None or r.get("comparison_pct_calc") is not None:
                bad_calc.append(f"第{r['_line']}列 三年平均為空，百分比也應為空")
        if bad_k:
            rep.error("seedling_reports", f"seedling_count 應＝千株原值×1000，不符 {len(bad_k)} 列", bad_k)
        if bad_calc:
            rep.error("seedling_reports", f"comparison_pct_calc 計算不符 {len(bad_calc)} 列", bad_calc)
        if bad_flag:
            rep.error("seedling_reports", f"dq_flag 應在官方與自算差超過 1 個百分點時才標 {len(bad_flag)} 列", bad_flag)
        flagged = sum(1 for r in rows if r.get("dq_flag"))
        rep.ok("seedling_reports", f"{len(rows)} 列，標記官方資訊有誤 {flagged} 列（12/15 實測為 7 列）")
    if "monthly_imports" in t:
        rows = t["monthly_imports"]
        min_date(rep, "monthly_imports", rows, "trade_month")
        check_codes(rep, "monthly_imports", rows, cm, "CCC", "commodity_code", "trade_month")
        bad = [f"第{r['_line']}列" for r in rows if r.get("value_twd") is not None
               and r.get("value_twd_k_raw") is not None and r["value_twd"] != r["value_twd_k_raw"] * 1000]
        if bad:
            rep.error("monthly_imports", f"value_twd 應＝千元原值×1000，不符 {len(bad)} 列", bad)
        cov = defaultdict(set)
        for r in rows:
            cov[r["commodity_code"]].add(r["trade_month"])
        expected = {k[1] for k, v in cm.items() if k[0] == "CCC" and any(x["series_role"] != "excluded" for x in v)}
        never = sorted(expected - set(cov))
        if never:
            rep.warn("monthly_imports", f"{len(never)} 個號列完全沒有資料（季節性進口或下載漏填，請確認）", never)
        for code, ms in sorted(cov.items()):
            rep.ok("monthly_imports", f"{code}: {len(ms)} 個月有進口，最晚 {max(ms)}")
        late = max((r["trade_month"] for r in rows), default=None)
        if late and late.strftime("%Y-%m") < end_month:
            rep.warn("monthly_imports", f"最晚只到 {late:%Y-%m}，規格要到 {end_month}")
    if "weather_daily" in t:
        rows = t["weather_daily"]
        min_date(rep, "weather_daily", rows, "obs_date")
        elems = ["temp_mean_c", "temp_max_c", "temp_min_c", "wind_speed_ms", "gust_ms", "precip_mm"]
        bad = []
        for r in rows:
            for e in elems:
                if (r.get(e) is None) == (r.get(e + "_code") is None):
                    bad.append(f"第{r['_line']}列 {e}={r.get(e)} {e}_code={r.get(e + '_code')}")
        if bad:
            rep.error("weather_daily", f"數值與 _code 應「恰好一個有值」，不符 {len(bad)} 處", bad)
        ey, em = map(int, end_month.split("-"))
        last = dt.date(ey + (em == 12), em % 12 + 1, 1) - dt.timedelta(days=1)
        days = (last - MVP_START).days + 1
        per = Counter(r["station_id"] for r in rows)
        stations = [r["station_id"] for r in t.get("weather_stations", [])] or sorted(per)
        for s in stations:
            n = sum(1 for r in rows if r["station_id"] == s and r["obs_date"] <= last)
            (rep.ok if n == days else rep.warn)("weather_daily", f"{s}: {n}/{days} 天（2024-01-01 到 {last}）")
    if "typhoon_events" in t:
        rows = t["typhoon_events"]
        bad = []
        for r in rows:
            land = r.get("land_warning_issued_at")
            if r.get("d0_date") != (land.date() if land else None):
                bad.append(f"第{r['_line']}列 d0_date 應＝陸上警報發布日")
            if r.get("in_event_analysis") != bool(land):
                bad.append(f"第{r['_line']}列 只有海警的颱風 in_event_analysis 應為 false")
            if not land and not r.get("analysis_note"):
                bad.append(f"第{r['_line']}列 只有海警要寫 analysis_note 備註")
            if r.get("event_type") != ("SEA_AND_LAND" if land else "SEA_ONLY"):
                bad.append(f"第{r['_line']}列 event_type 錯")
            if r.get("review_status") == "APPROVED" and not r.get("reviewed_by"):
                bad.append(f"第{r['_line']}列 APPROVED 要有 reviewed_by")
            seq = [r.get(k) for k in ("sea_warning_issued_at", "land_warning_issued_at",
                                      "land_warning_lifted_at", "sea_warning_lifted_at") if r.get(k)]
            if seq != sorted(seq):
                bad.append(f"第{r['_line']}列 警報時間順序錯")
            if r.get("sea_warning_issued_at") and r["sea_warning_issued_at"].year < 2024:
                bad.append(f"第{r['_line']}列 早於 2024")
            if r.get("sea_warning_issued_at") and r["sea_warning_issued_at"].date() > MVP_END:
                bad.append(f"第{r['_line']}列 海上警報發布晚於 2026-11-30，不在 MVP 範圍")
        if bad:
            rep.error("typhoon_events", f"{len(bad)} 處不符規則", bad)
        years = Counter(r["typhoon_id"][:4] for r in rows)
        want = {"2024": 4, "2025": 5, "2026": 5}
        (rep.ok if dict(years) == want else rep.warn)(
            "typhoon_events", f"各年颱風數 {dict(sorted(years.items()))}（截至 2026-11-30 應為 {want}）")
        pend = sum(1 for r in rows if r.get("review_status") != "APPROVED")
        if pend:
            rep.warn("typhoon_events", f"{pend} 筆尚未核准（儀表板只用 APPROVED）")
    if "source_documents" in t:
        rows = t["source_documents"]
        leak = [r["source_document_id"] for r in rows if re.search(r"api_key=(?!\*\*\*)[^&]+", r.get("url") or "")]
        if leak:
            rep.error("source_documents", "url 欄有未遮蔽的金鑰！請立即刪除並重新產生金鑰", leak)


def check_files_exist(rep, data: Path, loaded_meta):
    if "source_documents" not in loaded_meta:
        return
    miss = [r["file_path"] for r in loaded_meta["source_documents"]
            if not (data / r["file_path"].replace("\\", "/")).exists()]
    if miss:
        rep.warn("source_documents", f"{len(miss)} 個登記的原始檔找不到（合併 data 資料夾時漏了 bronze？）", miss)


# ---------------------------------------------------------------- 隔離檔
def check_quarantine(rep, data: Path, loaded, wanted):
    """隔離檔：有交 silver 的表就一定要有隔離檔；欄位固定 8 欄；每列要追得回原始檔與執行紀錄。"""
    docs = {r["source_document_id"] for r in loaded.get("source_documents", [])}
    runs = defaultdict(list)            # 同一個 run_id 可能有 extract、transform 兩列
    for r in loaded.get("etl_runs", []):
        runs[r["run_id"]].append(r)
    for name in QUARANTINE_TABLES:
        if name not in wanted or name not in loaded:
            continue
        label = f"{name}_quarantine"
        p = data / "quarantine" / f"{name}_quarantine.csv"
        if not p.exists():
            rep.error(label, "找不到隔離檔（沒有隔離資料也要交只有標題列的空檔）")
            continue
        header, rows = read_csv(p)
        if header != QUARANTINE_FIELDS:
            rep.error(label, f"欄位要剛好是 {QUARANTINE_FIELDS}（順序相同），現在是 {header}")
            continue
        bad = defaultdict(list)
        per_run = Counter()
        for i, r in enumerate(rows, start=2):
            if r["table_name"] != name:
                bad["table_name 要等於表名"].append(f"第{i}列 {r['table_name']!r}")
            reasons = [x.strip() for x in (r["reason"] or "").split(";") if x.strip()]
            if not reasons or not all(re.fullmatch(r"(DQ-\d{2}|SCHEMA) \S+", x) for x in reasons):
                bad["reason 要是「規則代號 英文短代號」，多個用 ; 分隔"].append(f"第{i}列 {r['reason']!r}")
            if not r["source_document_id"]:
                bad["source_document_id 不可空白"].append(f"第{i}列")
            elif docs and r["source_document_id"] not in docs:
                bad["source_document_id 在 source_documents 找不到"].append(f"第{i}列 {r['source_document_id']}")
            if not r["run_id"] or (runs and r["run_id"] not in runs):
                bad["run_id 在 etl_runs 找不到"].append(f"第{i}列 {r['run_id']!r}")
            if not r["raw_json"]:
                bad["raw_json 不可空白（要保留原始內容）"].append(f"第{i}列")
            else:
                try:
                    __import__("json").loads(r["raw_json"])
                except ValueError:
                    bad["raw_json 不是合法的 JSON"].append(f"第{i}列")
            _, err = parse_value("TIMESTAMPTZ", r["quarantined_at"] or "")
            if err or not r["quarantined_at"]:
                bad["quarantined_at 要是含時區的時間"].append(f"第{i}列 {r['quarantined_at']!r}")
            per_run[r["run_id"]] += 1
        for why, where in bad.items():
            rep.error(label, f"{why}：{len(where)} 列", where)
        if any(not r["record_pk"] for r in rows):
            rep.warn(label, f"record_pk 空白 {sum(not r['record_pk'] for r in rows)} 列（解析不到主鍵時可以空白，但請確認）")
        if any(not r["reason_detail"] for r in rows):
            rep.warn(label, f"reason_detail 空白 {sum(not r['reason_detail'] for r in rows)} 列（請寫中文說明，方便人工核對）")
        for rid, n in per_run.items():
            got = [r.get("rows_quarantine") for r in runs.get(rid, []) if r.get("rows_quarantine") is not None]
            if got and n not in {int(x) for x in got}:
                rep.warn(label, f"run_id {rid} 的 etl_runs.rows_quarantine＝{got}，隔離檔卻有 {n} 列")
        if not bad:
            stat = Counter(x.strip().split()[0] for r in rows for x in r["reason"].split(";") if x.strip())
            rep.ok(label, f"{len(rows)} 列" + (f"（{dict(sorted(stat.items()))}）" if stat else "（沒有隔離資料，空檔 OK）"))


# ---------------------------------------------------------------- 與解答比對
def compare(rep, name, spec, mine: list[dict], ref_path: Path):
    if not ref_path.exists():
        rep.warn(name, f"解答資料夾沒有 {ref_path.name}，略過比對")
        return
    _, ref_rows = read_csv(ref_path)
    pk = spec["pk"] or [c for c in spec["cols"] if c not in TRACE_COLS]
    cols = [c for c in spec["cols"] if c not in TRACE_COLS]

    def key(r):
        return tuple(str(r.get(k) if not isinstance(r.get(k), bool) else str(r[k]).lower()) for k in pk)

    def norm(c, v):
        if v is None or v == "":
            return ""
        typ = spec["cols"][c].typ
        if typ.startswith("NUMERIC"):
            return str(Decimal(v).normalize())
        if typ == "BOOLEAN":
            return str(v).lower()
        if typ == "TIMESTAMPTZ" and isinstance(v, str):
            return dt.datetime.fromisoformat(v).isoformat()
        if typ == "TIMESTAMPTZ":
            return v.isoformat()
        return str(v)

    ref = {}
    for r in ref_rows:
        typed = {c: (parse_value(spec["cols"][c].typ, r.get(c, "") or "")[0]) for c in spec["cols"]}
        ref[key(typed)] = typed
    me = {key(r): r for r in mine}
    only_me, only_ref = sorted(set(me) - set(ref)), sorted(set(ref) - set(me))
    diff = []
    for k in set(me) & set(ref):
        for c in cols:
            if norm(c, me[k].get(c)) != norm(c, ref[k].get(c)):
                diff.append(f"{k} {c}: 你={me[k].get(c)} 解答={ref[k].get(c)}")
    if only_me:
        rep.error(name, f"比解答多 {len(only_me)} 列", only_me)
    if only_ref:
        rep.error(name, f"比解答少 {len(only_ref)} 列", only_ref)
    if diff:
        rep.error(name, f"有 {len(diff)} 個欄位值和解答不同", diff)
    if not (only_me or only_ref or diff):
        rep.ok(name, f"和解答完全一致（{len(me)} 列，不比對 source_document_id/ingested_at）")


# ---------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description="Agri-Wire MVP ETL 驗收")
    ap.add_argument("--data", required=True, help="組員的 etl\\data 資料夾（底下有 silver、meta）")
    ap.add_argument("--schema", default=str(SPEC / "schema.sql"))
    ap.add_argument("--group", choices=list(GROUPS), help="只驗某一組的表")
    ap.add_argument("--tables", nargs="*", help="只驗這幾張表")
    ap.add_argument("--reference", help="解答的 silver 資料夾，逐表比對")
    ap.add_argument("--end-month", default=MVP_END.strftime("%Y-%m"), help="貿易與氣象應涵蓋到的月份（預設 2026-11）")
    ap.add_argument("--report", help="另存一份 Markdown 報告")
    a = ap.parse_args()

    data = Path(a.data)
    schema = parse_schema(Path(a.schema))
    wanted = a.tables or (GROUPS[a.group] if a.group else [n for g in GROUPS.values() for n in g])
    wanted = list(dict.fromkeys(wanted + list(META_TABLES)))
    rep = Report()
    loaded, missing = {}, []
    # 外鍵要用的父表也一起讀（只讀不判分）
    parents = {"products", "markets", "weather_stations", "countries"}
    for name in list(dict.fromkeys(wanted + sorted(parents))):
        if name not in schema:
            rep.error(name, "schema.sql 沒有這張表")
            continue
        got = load_table(data, name)
        if got is None:
            if name in wanted:
                missing.append(name)
            continue
        header, rows, src = got
        if name in wanted:
            print(f"\n== {name}（{src}）")
            loaded[name] = check_table(rep, name, schema[name], header, rows)
        else:
            loaded[name] = [{c: parse_value(schema[name]["cols"][c].typ, r.get(c, "") or "")[0]
                             for c in schema[name]["cols"]} for r in rows]
    # 主資料 5 張表來自種子檔，沒有 source_documents：只驗主資料時不要求它
    if "source_documents" in missing and not (set(wanted) - set(META_TABLES) - MASTER_TABLES):
        missing.remove("source_documents")
        rep.ok("source_documents", "只驗主資料，主資料沒有原始檔登記，略過")
    for name in missing:
        (rep.warn if name in {"weather_daily", "typhoon_events", "typhoon_warning_snapshots"} else rep.error)(
            name, "找不到檔案（還沒做或放錯資料夾）")
    print("\n== 外鍵與業務規則")
    for name in wanted:
        if name in loaded:
            check_fk(rep, name, schema[name], loaded[name], loaded, schema)
    business_rules(rep, {k: v for k, v in loaded.items() if k in wanted or k in parents}, code_map(), a.end_month)
    check_files_exist(rep, data, loaded)
    print("\n== 隔離檔")
    check_quarantine(rep, data, loaded, wanted)
    if a.reference:
        print("\n== 與解答比對")
        for name in wanted:
            if name == "typhoon_warning_snapshots":
                rep.ok(name, "快照只代表抓取當下，各人抓的時間不同，不和解答比對")
                continue
            if name in loaded and name not in META_TABLES:
                compare(rep, name, schema[name], loaded[name], Path(a.reference) / f"{name}.csv")
    verdict = "不合格" if rep.errors else "合格"
    print(f"\n結果：{verdict}（ERROR {rep.errors}、WARN {rep.warns}）")
    if a.report:
        Path(a.report).write_text(f"# ETL 驗收報告\n\n結果：**{verdict}**（ERROR {rep.errors}、WARN {rep.warns}）\n\n"
                                  + "\n".join(f"- {l}" for l in rep.lines) + "\n", encoding="utf-8")
    return 1 if rep.errors else 0


if __name__ == "__main__":
    sys.exit(main())
