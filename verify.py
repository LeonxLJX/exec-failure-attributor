"""
verify.py —— 评测（混淆矩阵/macro-F1/recall 自己算）、故障注入与不变量、
             字节级重放一致性、Temporal 式 workflow 重放演示。

这里没有 pytest / 单元测试框架：所有验证逻辑都是项目功能本身，由 run.py 调用。
"""
from __future__ import annotations

import copy
import json
import random

from traces import (LABELS, FAILURE_LABELS, EventStore, _events, canonical_json,
                    sha256_text)
from attribute import Attributor, StubModel
from repair import make_repair, validate_repair

INJECTIONS = ["duplicate_report", "out_of_order", "trace_truncation",
              "clock_skew", "downstream_500"]

INJECTION_CN = {
    "duplicate_report": "重复上报",
    "out_of_order": "乱序到达",
    "trace_truncation": "trace 截断",
    "clock_skew": "时钟跳变",
    "downstream_500": "模拟下游 500",
}


# ---------------------------------------------------------------------------
# 一条完整流水线（生成 -> 落库 -> 归因 -> 修复 -> 校验）
# ---------------------------------------------------------------------------

def run_pipeline(traces: list, db_path: str = ":memory:"):
    store = EventStore(db_path)
    model = StubModel()
    attributor = Attributor(store, model)
    records, seen = [], set()
    duplicates_consumed = 0
    for t in traces:
        key = (t["source"], t["external_id"])
        # 幂等消费：同一 (source, external_id) 只归因一次，重复上报只记 duplicate_ignored
        append = store.append_trace(t)
        if key in seen:
            duplicates_consumed += append["duplicates_ignored"]
            continue
        seen.add(key)
        rec = attributor.attribute_trace(t)
        rec["repair"] = make_repair(rec["label"], t, rec["evidence"])
        rec["repair_valid"], rec["repair_reason"] = validate_repair(rec["repair"], t)
        store.record_attribution(t["source"], t["external_id"], rec["label"],
                                 rec["rule_path"], rec["evidence"], rec["repair"],
                                 rec["model_called"])
        records.append(rec)
    return {"store": store, "model": model, "attributor": attributor,
            "records": records, "duplicates_consumed": duplicates_consumed}


def effective_label(store, source: str, external_id: str):
    """当前有效结论 = 唯一一条归因 + 按追加顺序叠加的 corrections，从不 UPDATE 原表。"""
    row = store.conn.execute(
        "SELECT label FROM attributions WHERE source=? AND external_id=?",
        (source, external_id)).fetchone()
    if not row:
        return None
    label = row[0]
    for (to_label,) in store.conn.execute(
            "SELECT to_label FROM corrections WHERE source=? AND external_id=? ORDER BY id",
            (source, external_id)).fetchall():
        label = to_label
    return label


def correction_demo(store, records: list) -> dict:
    """真跑一次"修正靠追加"：不 UPDATE attributions，只追加 corrections 事件。"""
    target = next((r for r in records if r["label"] == "UNATTRIBUTABLE"
                   and r["trace"]["truth_label"] == "DOWNSTREAM_5XX"), records[0])
    src, ext = target["trace"]["source"], target["trace"]["external_id"]
    before = {"label": effective_label(store, src, ext),
              "attributions": store.counts()["attributions"],
              "raw_events": store.counts()["raw_events"],
              "corrections": store.counts()["corrections"]}
    store.record_correction(src, ext, before["label"], "DOWNSTREAM_5XX",
                            "人工复核：upstream_status 5xx 证据在截断/脏类型下被降级，补证后改判")
    after = {"label": effective_label(store, src, ext),
             "attributions": store.counts()["attributions"],
             "raw_events": store.counts()["raw_events"],
             "corrections": store.counts()["corrections"]}
    return {"external_id": ext, "before": before, "after": after,
            "append_only_kept": (before["attributions"] == after["attributions"]
                                 and before["raw_events"] == after["raw_events"]
                                 and after["corrections"] == before["corrections"] + 1
                                 and after["label"] == "DOWNSTREAM_5XX")}


def result_fingerprint(store) -> str:
    """不含 created_at 等墙上时间，只含归因结论/证据/建议，用于字节级比对。"""
    rows = store.attribution_rows()
    blob = canonical_json([list(r) for r in rows])
    return sha256_text(blob)


def result_bytes(store) -> bytes:
    return canonical_json([list(r) for r in store.attribution_rows()]).encode("utf-8")


# ---------------------------------------------------------------------------
# 评测
# ---------------------------------------------------------------------------

def confusion_matrix(y_true: list, y_pred: list, labels: list) -> list:
    idx = {l: i for i, l in enumerate(labels)}
    m = [[0] * len(labels) for _ in range(len(labels))]
    assert len(y_true) == len(y_pred)
    for a, b in zip(y_true, y_pred):
        m[idx[a]][idx[b]] += 1
    return m


def _prf(tp: int, fp: int, fn: int):
    p = tp / (tp + fp) if (tp + fp) else 0.0
    r = tp / (tp + fn) if (tp + fn) else 0.0
    f = 2 * p * r / (p + r) if (p + r) else 0.0
    return p, r, f


def classification_metrics(cm: list, labels: list) -> dict:
    n = len(labels)
    per = {}
    for i, lab in enumerate(labels):
        tp = cm[i][i]
        fp = sum(cm[j][i] for j in range(n) if j != i)
        fn = sum(cm[i][j] for j in range(n) if j != i)
        p, r, f = _prf(tp, fp, fn)
        per[lab] = {"precision": round(p, 4), "recall": round(r, 4),
                    "f1": round(f, 4), "tp": tp, "fp": fp, "fn": fn,
                    "support": sum(cm[i]), "predicted": tp + fp}
    macro_f1 = sum(v["f1"] for v in per.values()) / n
    worst = min(labels, key=lambda l: per[l]["recall"])
    correct = sum(cm[i][i] for i in range(n))
    return {"per_class": per, "macro_f1": round(macro_f1, 4),
            "worst_recall_label": worst, "worst_recall": per[worst]["recall"],
            "accuracy": round(correct / max(1, sum(sum(r) for r in cm)), 4),
            "failure_macro_f1": round(sum(per[l]["f1"] for l in FAILURE_LABELS) / 5, 4)}


def evaluate(pipe: dict, traces: list) -> dict:
    store, model, records = pipe["store"], pipe["model"], pipe["records"]
    truth = {t["external_id"]: t["truth_label"] for t in traces}
    y_true = [truth[r["trace"]["external_id"]] for r in records]
    y_pred = [r["label"] for r in records]
    cm = confusion_matrix(y_true, y_pred, LABELS)
    cls = classification_metrics(cm, LABELS)

    repair_ok = sum(1 for r in records if r["repair_valid"])
    ev_total, ev_ok = 0, 0
    for r in records:
        for ev in ([r["evidence"]["primary"]] + r["evidence"]["supporting"]):
            ev_total += 1
            ev_ok += 1 if EventStore.verify_evidence(store.conn, ev) else 0

    dist = {l: sum(1 for x in y_pred if x == l) for l in LABELS}
    truth_dist = {l: sum(1 for x in y_true if x == l) for l in LABELS}
    modes = {}
    for r, lab in zip(records, y_pred):
        if lab == "OK":
            continue
        t = r["trace"]
        code = (t.get("error") or {}).get("code") or "NO_ERROR"
        k = f"{t['source']}/{code} -> {lab}"
        modes[k] = modes.get(k, 0) + 1
    top = [{"pattern": k, "count": v} for k, v in
           sorted(modes.items(), key=lambda kv: (-kv[1], kv[0]))[:5]]

    n = len(records)
    unique = len({(t["source"], t["external_id"]) for t in traces})
    return {
        "n_traces": n,
        "unique_input_traces": unique,
        "labels": LABELS,
        "confusion_matrix": cm,
        "per_class": cls["per_class"],
        "macro_f1": cls["macro_f1"],
        "failure_macro_f1": cls["failure_macro_f1"],
        "accuracy": cls["accuracy"],
        "worst_recall_label": cls["worst_recall_label"],
        "worst_recall": cls["worst_recall"],
        "repair_executable_pass_rate": round(repair_ok / n, 4),
        "repair_pass_count": repair_ok,
        "repair_fail_examples": [{"trace_id": r["trace"]["trace_id"], "reason": r["repair_reason"]}
                                 for r in records if not r["repair_valid"]][:5],
        "attribution_distribution": dist,
        "truth_distribution": truth_dist,
        "top_failure_modes": top,
        "model_calls": model.calls,
        "model_call_ratio": round(model.calls / n, 4),
        "rule_hits": pipe["attributor"].rule_hits,
        "evidence_mismatch_degraded": model.degradations,
        "evidence_replay_pass_rate": round(ev_ok / ev_total, 4) if ev_total else 0.0,
        "evidence_checked": ev_total,
        "db_counts": store.counts(),
        "trap_count": sum(1 for t in traces if t["trap"]),
        "dirty_count": sum(1 for t in traces if t["dirty"]),
        "exactly_one_attribution": (store.counts()["attributions"] == unique
                                    and len(records) == unique),
    }


# ---------------------------------------------------------------------------
# 故障注入 + 核心不变量
# ---------------------------------------------------------------------------

def inject(traces: list, kind: str, seed: int = 991) -> list:
    rng = random.Random(seed)
    out = copy.deepcopy(traces)
    if kind == "duplicate_report":
        out.extend(copy.deepcopy(out[:40]))
    elif kind == "out_of_order":
        rng.shuffle(out)
    elif kind == "trace_truncation":
        for t in out[:60]:
            t["events"] = t["events"][:2]  # 只剩 request/permission 片段
    elif kind == "clock_skew":
        for i, t in enumerate(out):
            t["received_at"] = ("1999-01-01T00:00:00Z" if i % 2
                                else "2099-12-31T23:59:59Z")
            for e in t["events"]:
                e["ts"] = t["received_at"]
    elif kind == "downstream_500":
        cnt = 0
        for t in out:
            if t["truth_label"] == "OK" and cnt < 30:
                cnt += 1
                t["upstream_status"] = 503
                lat = t["latency_ms"]
                t["latency_ms"] = min(lat, 500) if isinstance(lat, (int, float)) else 500
                t["status"] = "failed"
                t["error"] = {"code": "UPSTREAM_5XX",
                              "message": "injected downstream 500",
                              "field": "upstream_status", "constraint": "upstream_status=503"}
                t["events"] = _events(t)
    else:
        raise ValueError(kind)
    return out


def check_invariants(traces: list, pipe: dict) -> dict:
    store, records = pipe["store"], pipe["records"]
    unique = {(t["source"], t["external_id"]) for t in traces}
    keys = [(r["trace"]["source"], r["trace"]["external_id"]) for r in records]
    db_keys = [(s, e) for s, e, *_ in store.attribution_rows()]
    checks = {
        "归因总数 == 输入 trace 数": store.counts()["attributions"] == len(unique),
        "无漏判": (len(records) == len(unique)
                 and all(r["label"] in LABELS for r in records)
                 and set(db_keys) == unique),
        "无重复归因": (len(keys) == len(set(keys))
                   and len(db_keys) == len(set(db_keys))
                   and set(keys) == unique),
        "append-only 事件可回放": all(
            EventStore.verify_evidence(store.conn, r["evidence"]["primary"])
            for r in records if r["evidence"]["primary"]),
    }
    return {"checks": checks, "ok": all(checks.values()),
            "alarm": None if all(checks.values()) else
                     "ALARM: " + ",".join(k for k, v in checks.items() if not v),
            "unique_traces": len(unique), "raw_input_count": len(traces),
            "attributions": store.counts()["attributions"],
            "duplicate_ignored": store.counts()["duplicate_ignored"],
            "model_calls": store.counts()["model_calls"]}


def replay_consistency(traces: list) -> dict:
    a = run_pipeline(copy.deepcopy(traces), ":memory:")
    b = run_pipeline(copy.deepcopy(traces), ":memory:")
    ba, bb = result_bytes(a["store"]), result_bytes(b["store"])
    ha, hb = sha256_text(ba.decode()), sha256_text(bb.decode())
    out = {"hash_run1": ha, "hash_run2": hb, "bytes_run1": len(ba),
           "bytes_run2": len(bb), "byte_identical": ba == bb,
           "rows": len(a["records"]),
           "model_calls_run1": a["model"].calls, "model_calls_run2": b["model"].calls}
    a["store"].close()
    b["store"].close()
    return out


# ---------------------------------------------------------------------------
# Temporal 式 workflow 重放：失败重放后状态一致、副作用不重复
# ---------------------------------------------------------------------------

WF_STEPS = ["fetch_input", "charge_quota", "call_sandbox", "write_result"]
WF_SIDE_EFFECTS = {"charge_quota", "write_result"}


class ReplayWorkflow:
    def __init__(self, store: EventStore, run_id: str = "wf-demo-1"):
        self.store, self.run_id = store, run_id
        self.state, self.effects = {}, {}

    def _append(self, step: str, kind: str, payload: dict) -> bool:
        cur = self.store.conn.execute(
            "INSERT OR IGNORE INTO workflow_events(run_id,step,kind,payload_json)"
            " VALUES (?,?,?,?)",
            (self.run_id, step, kind, canonical_json(payload)))
        self.store.conn.commit()
        return cur.rowcount == 1

    def restore(self):
        """从 append-only 历史事件重建状态（Temporal 式重放）。"""
        self.state, self.effects = {}, {}
        rows = self.store.conn.execute(
            "SELECT step,kind,payload_json FROM workflow_events WHERE run_id=? ORDER BY id",
            (self.run_id,)).fetchall()
        for step, kind, pj in rows:
            if kind == "completed":
                self.state[step] = {"status": "done", "value": json.loads(pj)["value"]}
                if step in WF_SIDE_EFFECTS:
                    self.effects[step] = self.effects.get(step, 0) + 1

    def fingerprint(self) -> str:
        return sha256_text(canonical_json({"state": self.state, "effects": self.effects}))

    def run(self, fail_at: str | None = None) -> dict:
        self.restore()
        executed, failed = [], None
        for step in WF_STEPS:
            if self.state.get(step, {}).get("status") == "done":
                continue  # 重放：已完成步骤不再执行，副作用不重复
            if step == fail_at:
                self._append(step, "failed", {"reason": "injected upstream 503"})
                failed = step
                break
            value = {"fetch_input": "trace-batch-001", "charge_quota": "quota-1",
                     "call_sandbox": "sandbox-result-ok", "write_result": "result-row-1"}[step]
            newly = self._append(step, "completed", {"value": value})
            if newly and step in WF_SIDE_EFFECTS:
                self.effects[step] = self.effects.get(step, 0) + 1
            self.state[step] = {"status": "done", "value": value}
            executed.append(step)
        return {"executed": executed, "failed_at": failed,
                "fingerprint": self.fingerprint(), "effects": dict(self.effects),
                "state": copy.deepcopy(self.state)}


def workflow_replay_demo() -> dict:
    store = EventStore(":memory:")
    wf = ReplayWorkflow(store)
    r1 = wf.run(fail_at="call_sandbox")
    r2 = wf.run()
    r3 = wf.run()
    log = store.conn.execute("SELECT COUNT(*) FROM workflow_events").fetchone()[0]
    store.close()
    checks = {
        "首次在 call_sandbox 失败": r1["failed_at"] == "call_sandbox",
        "重放补齐剩余步骤": set(r2["executed"]) == {"call_sandbox", "write_result"},
        "重放后状态一致": r2["fingerprint"] == r3["fingerprint"],
        "副作用不重复": (r1["effects"] == {"charge_quota": 1}
                     and r2["effects"] == {"charge_quota": 1, "write_result": 1}
                     and r3["effects"] == r2["effects"]),
        "历史只追加": log == 5,  # 首次 3 条 + 重放补 2 条，第三次重放 0 条
    }
    return {"runs": [r1, r2, r3], "history_events": log, "checks": checks,
            "ok": all(checks.values())}
