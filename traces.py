"""
traces.py —— 合成执行 trace 生成器 + append-only sqlite 事件存储。

只有标准库 + sqlite3。固定 seed，结果可复现。
设计要点：
  * 幂等键 (source, external_id)，事件表 raw_events 只追加不修改，修正靠 corrections 追加。
  * 每条 trace 被拆成若干原始事件片段；evidence_json 通过 raw_event_id + payload_sha256
    精确定位到原始 trace 片段，可用 verify_evidence() 回放核对。
  * 500 条样本覆盖：正常、5 类失败、UNATTRIBUTABLE 兜底、边界值、脏数据、陷阱样本
    （"看起来像 A 其实是 B"）。
"""
from __future__ import annotations

import hashlib
import json
import random
import sqlite3
from pathlib import Path

SEED = 20261214
N_TRACES = 500

# 归因标签全集：OK = 判定无失败；中间 5 类 = 穷举互斥的失败类别；最后 = 兜底
LABELS = [
    "OK",
    "SCHEMA_ERROR",
    "ARG_ERROR",
    "TIMEOUT",
    "PERMISSION",
    "DOWNSTREAM_5XX",
    "UNATTRIBUTABLE",
]
FAILURE_LABELS = ["SCHEMA_ERROR", "ARG_ERROR", "TIMEOUT", "PERMISSION", "DOWNSTREAM_5XX"]
FALLBACK_LABEL = "UNATTRIBUTABLE"
RULE_LABELS = ["OK"] + FAILURE_LABELS[:4]          # 规则层负责（含 OK 短路）
MODEL_LABELS = ["DOWNSTREAM_5XX", "UNATTRIBUTABLE"]  # 只有这些才允许模型出手

SOURCES = ["sandbox", "tool_call", "crawl"]

SCHEMA_CODES = ["SCHEMA_MISMATCH", "MISSING_REQUIRED_FIELD", "UNKNOWN_FIELD", "TYPE_MISMATCH"]
ARG_CODES = ["ARG_INVALID", "ARG_OUT_OF_RANGE", "ARG_ENUM_VIOLATION", "ARG_INVALID_FORMAT"]
TIMEOUT_CODES = ["TIMEOUT", "DEADLINE_EXCEEDED", "CONTEXT_DEADLINE_EXCEEDED"]
PERM_CODES = ["PERMISSION_DENIED", "EACCES", "FORBIDDEN", "SCOPE_MISSING"]
UPSTREAM_CODES = ["UPSTREAM_5XX", "UPSTREAM_ERROR", "BAD_GATEWAY", "SERVICE_UNAVAILABLE"]

TOOL_SPECS = {
    "sandbox": {
        "tool": "sandbox.exec",
        "required": ["image", "cmd", "timeout_ms"],
        "properties": {
            "image": {"type": "string"},
            "cmd": {"type": "string"},
            "timeout_ms": {"type": "integer", "min": 100, "max": 60000},
            "network": {"type": "boolean"},
        },
        "default_args": {"image": "python:3.13", "cmd": "python main.py",
                         "timeout_ms": 30000, "network": False},
        "range_field": "timeout_ms", "range": (100, 60000),
        "enum_field": None, "enum": None,
    },
    "tool_call": {
        "tool": "search_docs",
        "required": ["query", "top_k", "mode"],
        "properties": {
            "query": {"type": "string"},
            "top_k": {"type": "integer", "min": 1, "max": 20},
            "mode": {"type": "string", "enum": ["semantic", "keyword"]},
        },
        "default_args": {"query": "agent sandbox docs", "top_k": 5, "mode": "semantic"},
        "range_field": "top_k", "range": (1, 20),
        "enum_field": "mode", "enum": ["semantic", "keyword"],
    },
    "crawl": {
        "tool": "crawl_url",
        "required": ["url", "max_depth", "render_js"],
        "properties": {
            "url": {"type": "string", "format": "uri"},
            "max_depth": {"type": "integer", "min": 1, "max": 5},
            "render_js": {"type": "boolean"},
        },
        "default_args": {"url": "https://example.com/docs/a", "max_depth": 2, "render_js": True},
        "range_field": "max_depth", "range": (1, 5),
        "enum_field": None, "enum": None,
    },
}

# 配额：500 条，含正常 + 5 类失败 + 兜底
QUOTA = {
    "OK": 90,
    "SCHEMA_ERROR": 80,
    "ARG_ERROR": 80,
    "TIMEOUT": 70,
    "PERMISSION": 60,
    "DOWNSTREAM_5XX": 80,
    "UNATTRIBUTABLE": 40,
}


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, default=str)


def sha256_text(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def flatten_paths(obj, prefix: str = "", out=None):
    """把嵌套 dict 摊平成 {路径: 值}，list 不再下钻（只保留整体值）。"""
    if out is None:
        out = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            p = f"{prefix}.{k}" if prefix else str(k)
            if isinstance(v, dict):
                flatten_paths(v, p, out)
            else:
                out[p] = v
    return out


def _logical_ts(seq: int) -> str:
    """逻辑时钟：不用墙上时间，保证重放字节级一致。"""
    base = 1765670400  # 2026-12-14T00:00:00Z
    return f"T+{base + seq:010d}"


# ---------------------------------------------------------------------------
# 生成器
# ---------------------------------------------------------------------------

def _base_trace(i: int, source: str, rng: random.Random) -> dict:
    spec = TOOL_SPECS[source]
    ext = f"ext-{i:05d}"
    args = dict(spec["default_args"])
    return {
        "trace_id": f"tr-{i:05d}",
        "source": source,
        "external_id": ext,
        "schema": {
            "tool": spec["tool"],
            "required": list(spec["required"]),
            "properties": json.loads(json.dumps(spec["properties"])),
            "missing_fields": [],
            "unknown_fields": [],
            "type_mismatch_field": None,
        },
        "args": args,
        "timeout_ms": rng.choice([5000, 8000, 15000, 30000]),
        "permission": {
            "required_scope": f"{source}:execute",
            "granted_scopes": [f"{source}:execute", "trace:read"],
            "denied": False,
        },
        "upstream_status": 200,
        "latency_ms": rng.randint(60, 3000),
        "error": None,
        "status": "ok",
        "received_at": _logical_ts(i),
        "trap": False,
        "trap_note": "",
        "boundary": False,
        "boundary_note": "",
        "dirty": False,
        "dirty_note": [],
        "truth_label": "OK",
    }


def _err(code: str, message: str, field: str | None = None, constraint: str | None = None) -> dict:
    e = {"code": code, "message": message}
    if field is not None:
        e["field"] = field
    if constraint is not None:
        e["constraint"] = constraint
    return e


def _mark_trap(t: dict, note: str):
    t["trap"] = True
    t["trap_note"] = note


def _apply_label(t: dict, label: str, rng: random.Random):
    """按真值标签注入结构化证据（不靠 error.message 文本猜）。"""
    t["truth_label"] = label
    spec = TOOL_SPECS[t["source"]]
    args = t["args"]
    sch = t["schema"]

    if label == "OK":
        t["upstream_status"] = rng.choice([200, 200, 201, 204])
        t["latency_ms"] = rng.randint(60, int(t["timeout_ms"] * 0.9))
        t["error"] = None
        t["status"] = "ok"
        if rng.random() < 0.20:  # 边界样本：贴着超时线但没超
            t["latency_ms"] = t["timeout_ms"] - 1
            t["boundary"] = True
            t["boundary_note"] = "latency_ms == timeout_ms - 1"
        return

    t["status"] = "failed"

    if label == "SCHEMA_ERROR":
        variant = rng.choice(["missing", "unknown", "type"])
        if variant == "missing":
            f = rng.choice(spec["required"])
            args.pop(f, None)
            sch["missing_fields"] = [f]
            t["error"] = _err("MISSING_REQUIRED_FIELD",
                              f"required field {f} absent", f"args.{f}")
        elif variant == "unknown":
            f = "extra_debug_flag"
            args[f] = True
            sch["unknown_fields"] = [f]
            t["error"] = _err("UNKNOWN_FIELD", f"field {f} not declared",
                              f"args.{f}")
        else:
            rf = spec["range_field"]
            if rf and spec["properties"][rf]["type"] == "integer":
                f = rf
            elif "cmd" in args:
                f = "cmd"
            else:
                f = "query"
            args[f] = "not-a-number"
            sch["type_mismatch_field"] = f"args.{f}"
            t["error"] = _err("TYPE_MISMATCH", f"field {f} has wrong type",
                              f"args.{f}", "type=integer")
        t["latency_ms"] = rng.randint(20, 300)
        t["upstream_status"] = 400
        # 陷阱：表面像参数错（error.code=ARG_INVALID），真实是 schema 缺字段
        if rng.random() < 0.25 and variant == "missing":
            t["error"]["code"] = "ARG_INVALID"
            t["error"]["message"] = "looks like a bad argument value"
            _mark_trap(t, "SCHEMA_ERROR 伪装成 ARG_ERROR（error.code 误导，schema.missing_fields 才是证据）")

    elif label == "ARG_ERROR":
        variant = rng.choice(["range", "enum", "format"])
        if variant == "range" and spec["range_field"]:
            f = spec["range_field"]
            lo, hi = spec["range"]
            args[f] = hi + rng.randint(1, 50)
            t["error"] = _err("ARG_OUT_OF_RANGE", f"{f} out of range",
                              f"args.{f}", f"min={lo},max={hi}")
        elif variant == "enum" and spec["enum_field"]:
            f = spec["enum_field"]
            args[f] = "hybrid"
            t["error"] = _err("ARG_ENUM_VIOLATION", f"{f} not in enum",
                              f"args.{f}", "enum=[" + ",".join(spec["enum"]) + "]")
        else:
            f = "url" if "url" in args else "query" if "query" in args else "cmd"
            args[f] = "not-a-valid-uri"
            t["error"] = _err("ARG_INVALID_FORMAT", f"{f} format invalid",
                              f"args.{f}", "format=uri|non-empty-string")
        t["latency_ms"] = rng.randint(20, 500)
        t["upstream_status"] = 422
        if rng.random() < 0.20:
            t["error"]["message"] = "schema mismatch reported by caller (misleading text)"
            _mark_trap(t, "ARG_ERROR 的文本伪装成 SCHEMA_ERROR，规则只读 error.code/error.field")

    elif label == "TIMEOUT":
        t["timeout_ms"] = rng.choice([5000, 8000, 15000])
        # 边界样本：恰好等于阈值
        equal = rng.random() < 0.15
        t["latency_ms"] = t["timeout_ms"] if equal else t["timeout_ms"] + rng.randint(1, 9000)
        if equal:
            t["boundary"] = True
            t["boundary_note"] = "latency_ms == timeout_ms（>= 判定边界）"
        t["status"] = "timeout"
        t["error"] = _err(rng.choice(TIMEOUT_CODES), "execution exceeded deadline",
                          "timeout_ms", f"timeout_ms={t['timeout_ms']},latency_ms={t['latency_ms']}")
        t["upstream_status"] = rng.choice([None, 200, 408])
        if rng.random() < 0.15:
            t["error"]["message"] = "upstream gateway error string present but no 5xx status"
            _mark_trap(t, "TIMEOUT 文本里含 gateway 字样，但无 5xx 状态")

    elif label == "PERMISSION":
        if rng.random() < 0.5:
            t["permission"]["denied"] = True
            t["error"] = _err(rng.choice(PERM_CODES[:3]),
                              "sandbox policy rejected the call",
                              "permission.granted_scopes")
        else:
            t["permission"]["granted_scopes"] = ["trace:read"]
            t["error"] = _err("SCOPE_MISSING", f"scope {t['permission']['required_scope']} not granted",
                              "permission.required_scope",
                              f"required_scope={t['permission']['required_scope']}")
        t["latency_ms"] = rng.randint(10, 400)
        t["upstream_status"] = 403
        if rng.random() < 0.25:
            t["upstream_status"] = 503
            t["error"]["message"] = "upstream said 503 in free text (misleading)"
            _mark_trap(t, "PERMISSION 同时带 503 上游状态，规则优先级保证判权限")

    elif label == "DOWNSTREAM_5XX":
        t["upstream_status"] = rng.choice([500, 502, 503, 503, 504])
        t["error"] = _err(rng.choice(UPSTREAM_CODES), "upstream service failed",
                          "upstream_status", f"upstream_status={t['upstream_status']}")
        t["latency_ms"] = rng.randint(50, int(t["timeout_ms"] * 0.6))
        # 陷阱：延时也超了阈值，但真实原因是下游 5xx（不能被超时规则抢走）
        if rng.random() < 0.22:
            t["latency_ms"] = t["timeout_ms"] + rng.randint(1, 500)
            t["boundary"] = True
            t["boundary_note"] = "latency_ms 超 timeout_ms 但主因是上游 5xx"
            _mark_trap(t, "DOWNSTREAM_5XX 的 latency 也超 timeout，靠规则优先级与模型证据区分")

    elif label == "UNATTRIBUTABLE":
        t["upstream_status"] = rng.choice([None, 200, 429, "503"])
        t["latency_ms"] = rng.choice([None, rng.randint(20, 1000)])
        t["error"] = _err(rng.choice(["UNKNOWN_INTERNAL", "OPAQUE_FAILURE", "WRAPPER_ERROR"]),
                          "opaque failure without structured cause")
        t["status"] = rng.choice(["failed", "failed", "unknown"])
        if rng.random() < 0.20:
            t["error"]["message"] = "request timeout-ish wording, but latency is tiny"
            _mark_trap(t, "文本含 timeout 字样但无超时结构化证据")


def _add_dirt(t: dict, rng: random.Random):
    """叠加脏数据：噪声字段、误导文本、脏类型，以及会真实磨损结构化证据的脏数据。

    最后几种是"证据磨损"：不改真值标签，但让规则/模型拿不到判定依据，
    从而产生真实误判（这些误判会进入混淆矩阵，不允许被特殊照顾）。
    """
    t["dirty"] = True
    kind = rng.choice([
        "noise_arg", "message", "dirty_status", "drop_schema",
        "wear_latency", "wear_error_field", "wear_permission", "wear_upstream_type",
    ])
    if kind == "noise_arg":
        t["args"]["_debug_note"] = "caller-added junk"
        t["dirty_note"].append("args 多了未在 schema.unknown_fields 登记的噪声字段")
    elif kind == "message":
        if t["error"]:
            t["error"]["message"] += " [caller appended: permission denied or timeout, unverified]"
        t["dirty_note"].append("error.message 被追加未经验证的误导文本")
    elif kind == "dirty_status":
        t["upstream_status"] = "503"
        t["dirty_note"].append("upstream_status 是字符串而非整数")
    elif kind == "drop_schema":
        t.pop("schema", None)
        t["dirty_note"].append("schema 整块缺失")
    elif kind == "wear_latency":
        t["latency_ms"] = None
        t["dirty_note"].append("latency_ms 计时丢失")
    elif kind == "wear_error_field":
        if t["error"]:
            t["error"].pop("field", None)
        t["dirty_note"].append("error.field 丢失，参数名不可定位")
    elif kind == "wear_permission":
        t.pop("permission", None)
        t["dirty_note"].append("permission 整块丢失")
    else:
        t["upstream_status"] = "503"
        t["dirty_note"].append("upstream_status 脏类型，模型证据无法互证")


def _events(t: dict) -> list:
    """把 trace 切成 append-only 原始事件片段。"""
    payloads = [
        ("request", {"schema": t.get("schema"), "args": t.get("args"),
                     "timeout_ms": t.get("timeout_ms")}),
        ("permission", {"permission": t.get("permission")}),
        ("upstream", {"upstream_status": t.get("upstream_status"),
                      "latency_ms": t.get("latency_ms")}),
        ("result", {"status": t.get("status"), "error": t.get("error")}),
        ("meta", {"source": t["source"], "external_id": t["external_id"],
                  "received_at": t["received_at"], "trace_id": t["trace_id"]}),
    ]
    return [{"seq": i, "ts": _logical_ts(i), "phase": p, "payload": payload}
            for i, (p, payload) in enumerate(payloads)]


def generate(n: int = N_TRACES, seed: int = SEED) -> list:
    rng = random.Random(seed)
    labels = []
    for lab, cnt in QUOTA.items():
        labels.extend([lab] * cnt)
    assert len(labels) == n, (len(labels), n)
    rng.shuffle(labels)
    traces = []
    for i, lab in enumerate(labels):
        source = SOURCES[i % len(SOURCES)]
        t = _base_trace(i, source, rng)
        _apply_label(t, lab, rng)
        if rng.random() < 0.085:
            _add_dirt(t, rng)
        t["events"] = _events(t)
        traces.append(t)
    return traces


# ---------------------------------------------------------------------------
# append-only 事件存储
# ---------------------------------------------------------------------------

DDL = """
CREATE TABLE IF NOT EXISTS raw_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    source        TEXT NOT NULL,
    external_id   TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    ts            TEXT NOT NULL,
    phase         TEXT NOT NULL,
    payload_json  TEXT NOT NULL,
    received_at   TEXT NOT NULL,
    UNIQUE(source, external_id, seq)
);
CREATE TABLE IF NOT EXISTS duplicate_ignored (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    source      TEXT NOT NULL,
    external_id TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    reason      TEXT NOT NULL,
    UNIQUE(source, external_id, seq, reason)
);
CREATE TABLE IF NOT EXISTS attributions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    source        TEXT NOT NULL,
    external_id   TEXT NOT NULL,
    label         TEXT NOT NULL,
    rule_path     TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    repair_json   TEXT NOT NULL,
    model_called  INTEGER NOT NULL,
    created_at    TEXT NOT NULL,
    UNIQUE(source, external_id)
);
CREATE TABLE IF NOT EXISTS model_calls (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    source      TEXT NOT NULL,
    external_id TEXT NOT NULL,
    input_json  TEXT NOT NULL,
    output_json TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS corrections (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    source      TEXT NOT NULL,
    external_id TEXT NOT NULL,
    from_label  TEXT NOT NULL,
    to_label    TEXT NOT NULL,
    reason      TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS workflow_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id      TEXT NOT NULL,
    step        TEXT NOT NULL,
    kind        TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    UNIQUE(run_id, step, kind)
);
"""


class EventStore:
    """raw_events 只追加；所有修正通过 corrections 追加记录，绝不 UPDATE/DELETE。"""

    def __init__(self, path: str):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path)
        self.conn.executescript(DDL)
        self.conn.commit()
        self._ev_cache = {}
        self._clock = 0

    def tick(self) -> str:
        self._clock += 1
        return _logical_ts(self._clock)

    def append_trace(self, t: dict) -> dict:
        ids, dups = [], 0
        for e in t["events"]:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO raw_events"
                "(source,external_id,seq,ts,phase,payload_json,received_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (t["source"], t["external_id"], e["seq"], e["ts"], e["phase"],
                 canonical_json(e["payload"]), t["received_at"]),
            )
            if cur.rowcount == 0:
                dups += 1
                self.conn.execute(
                    "INSERT OR IGNORE INTO duplicate_ignored(source,external_id,seq,reason)"
                    " VALUES (?,?,?,?)",
                    (t["source"], t["external_id"], e["seq"], "idempotent_key_hit"),
                )
            else:
                ids.append(cur.lastrowid)
        self.conn.commit()
        return {"raw_event_ids": ids, "duplicates_ignored": dups}

    def _rows(self, source: str, external_id: str):
        return self.conn.execute(
            "SELECT id,seq,ts,phase,payload_json FROM raw_events"
            " WHERE source=? AND external_id=? ORDER BY seq",
            (source, external_id),
        ).fetchall()

    def evidence_for(self, source: str, external_id: str, field_path: str):
        """定位到包含 field_path 的原始事件片段，产出可回放的 evidence_json。"""
        key = (source, external_id, field_path)
        if key in self._ev_cache:
            return self._ev_cache[key]
        for rid, seq, ts, phase, payload_json in self._rows(source, external_id):
            flat = flatten_paths(json.loads(payload_json))
            if field_path in flat:
                ev = {
                    "evidence_id": f"ev-{external_id}-{field_path.replace('.', '-')}",
                    "trace_id": f"tr-{external_id[4:]}",
                    "source": source,
                    "external_id": external_id,
                    "raw_event_id": rid,
                    "event_seq": seq,
                    "phase": phase,
                    "event_ts": ts,
                    "field_path": field_path,
                    "observed": flat[field_path],
                    "payload_sha256": sha256_text(payload_json),
                    "snippet": payload_json,
                }
                self._ev_cache[key] = ev
                return ev
        self._ev_cache[key] = None
        return None

    def all_evidence(self, source: str, external_id: str, field_paths: list) -> list:
        out = []
        for fp in field_paths:
            ev = self.evidence_for(source, external_id, fp)
            if ev:
                out.append(ev)
        return out

    @staticmethod
    def verify_evidence(conn, evidence: dict) -> bool:
        """回放：按 raw_event_id 取原文，核对 sha256 与 observed 值。"""
        if not evidence or "raw_event_id" not in evidence:
            return False
        row = conn.execute("SELECT payload_json FROM raw_events WHERE id=?",
                           (evidence["raw_event_id"],)).fetchone()
        if not row or sha256_text(row[0]) != evidence["payload_sha256"]:
            return False
        flat = flatten_paths(json.loads(row[0]))
        return (evidence["field_path"] in flat
                and flat[evidence["field_path"]] == evidence["observed"])

    def record_attribution(self, source, external_id, label, rule_path,
                           evidence, repair, model_called) -> bool:
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO attributions"
            "(source,external_id,label,rule_path,evidence_json,repair_json,model_called,created_at)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (source, external_id, label, rule_path, canonical_json(evidence),
             canonical_json(repair), 1 if model_called else 0, self.tick()),
        )
        self.conn.commit()
        return cur.rowcount == 1

    def record_model_call(self, source, external_id, inp, out):
        self.conn.execute(
            "INSERT INTO model_calls(source,external_id,input_json,output_json,created_at)"
            " VALUES (?,?,?,?,?)",
            (source, external_id, canonical_json(inp), canonical_json(out), self.tick()),
        )
        self.conn.commit()

    def record_correction(self, source, external_id, from_label, to_label, reason):
        """修正靠追加：不改 attributions，追加一条 correction 后再追加一条新版本归因。"""
        self.conn.execute(
            "INSERT INTO corrections(source,external_id,from_label,to_label,reason,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (source, external_id, from_label, to_label, reason, self.tick()),
        )
        self.conn.commit()

    def attribution_rows(self):
        return self.conn.execute(
            "SELECT source,external_id,label,rule_path,evidence_json,repair_json,model_called"
            " FROM attributions ORDER BY source,external_id"
        ).fetchall()

    def counts(self):
        return {
            "raw_events": self.conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0],
            "attributions": self.conn.execute("SELECT COUNT(*) FROM attributions").fetchone()[0],
            "duplicate_ignored": self.conn.execute("SELECT COUNT(*) FROM duplicate_ignored").fetchone()[0],
            "model_calls": self.conn.execute("SELECT COUNT(*) FROM model_calls").fetchone()[0],
            "corrections": self.conn.execute("SELECT COUNT(*) FROM corrections").fetchone()[0],
        }

    def close(self):
        self.conn.close()
