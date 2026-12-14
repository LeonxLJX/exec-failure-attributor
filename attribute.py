"""
attribute.py —— 5 类失败归因器 + 本地确定性 stub 模型。

边界（这是本项目最重要的取舍）：
  * R0~R4 全部是确定性规则，负责 OK 短路 + 5 类失败里的前 4 类
    （SCHEMA_ERROR / ARG_ERROR / TIMEOUT / PERMISSION）。
  * 只有第 5 类 DOWNSTREAM_5XX 和 UNATTRIBUTABLE 兜底才允许走 stub 模型。
  * 模型输出必须带 evidence_id；证据对不上（伪造/缺失/字段不符）一律降级 UNATTRIBUTABLE。
  * 规则按固定优先级 first-match，天然互斥且穷举：每条 trace 有且只有一条归因，
    绝不会出现"没判定"。
"""
from __future__ import annotations

from traces import (ARG_CODES, FALLBACK_LABEL, LABELS, MODEL_LABELS, PERM_CODES,
                    SCHEMA_CODES, TIMEOUT_CODES, UPSTREAM_CODES, canonical_json,
                    flatten_paths, sha256_text)

# 规则可能引用的字段路径（用于把 evidence 定位到原始事件片段）
CANDIDATE_FIELDS = [
    "status", "error.code", "error.field", "error.constraint",
    "timeout_ms", "upstream_status", "latency_ms",
    "schema.required", "schema.missing_fields", "schema.unknown_fields",
    "schema.type_mismatch_field", "schema.properties",
    "permission.required_scope", "permission.granted_scopes", "permission.denied",
]


class StubModel:
    """本地确定性 stub：不联网、无 API key、无随机性（只由输入 hash 决定）。"""

    NAME = "local-deterministic-stub-v1"

    def __init__(self):
        self.calls = 0
        self.mismatches = 0
        self.degradations = 0
        self.outputs = []

    def classify(self, trace: dict, candidates: list) -> dict:
        self.calls += 1
        features = {
            "upstream_status": trace.get("upstream_status"),
            "error_code": (trace.get("error") or {}).get("code"),
            "latency_ms": trace.get("latency_ms"),
            "timeout_ms": trace.get("timeout_ms"),
            "candidate_evidence_ids": [e["evidence_id"] for e in candidates],
        }
        inp = {"model": self.NAME, "trace_id": trace["trace_id"], "features": features}

        up = trace.get("upstream_status")
        code = (trace.get("error") or {}).get("code")
        upstream_ev = next((e for e in candidates if e["field_path"] == "upstream_status"), None)
        error_ev = next((e for e in candidates if e["field_path"] == "error.code"), None)

        if isinstance(up, int) and 500 <= up <= 599 and code in UPSTREAM_CODES and upstream_ev:
            label, ev = "DOWNSTREAM_5XX", upstream_ev
        else:
            label, ev = FALLBACK_LABEL, (error_ev or (candidates[0] if candidates else None))

        evidence_id = ev["evidence_id"] if ev else "ev-none"
        # 模拟模型"幻觉"：脏数据样本上按输入 hash 确定性地伪造一个 evidence_id，
        # 用来证明证据校验/降级链路不是摆设。
        digest = sha256_text(canonical_json(inp))
        if trace.get("dirty") and digest[0] in "01234567":
            evidence_id = "ev-forged-" + digest[:8]

        out = {"model": self.NAME, "label": label, "evidence_id": evidence_id,
               "confidence": 0.87 if label == "DOWNSTREAM_5XX" else 0.31,
               "input_hash": digest}
        self.outputs.append({"input": inp, "output": out})
        return {"input": inp, "output": out}

    @staticmethod
    def validate(out: dict, candidates: list, trace: dict):
        """证据校验：id 必须在候选里，且判定依据字段与 observed 值真实匹配。"""
        by_id = {e["evidence_id"]: e for e in candidates}
        ev = by_id.get(out.get("evidence_id"))
        if ev is None:
            return False, None
        if out.get("label") == "DOWNSTREAM_5XX":
            up = ev["observed"]
            code = (trace.get("error") or {}).get("code")
            if not (ev["field_path"] == "upstream_status"
                    and isinstance(up, int) and 500 <= up <= 599
                    and code in UPSTREAM_CODES):
                return False, ev
        elif out.get("label") != FALLBACK_LABEL:
            return False, ev
        return True, ev


class Attributor:
    def __init__(self, store, model: StubModel):
        self.store = store
        self.model = model
        self.rule_hits = {}
        self.model_used = 0

    def _candidates(self, t: dict) -> list:
        fields = list(CANDIDATE_FIELDS)
        # 把具体参数名也纳入候选，保证修复建议的参数名能在原文里被定位
        for k in (t.get("args") or {}):
            fields.append(f"args.{k}")
        sch = t.get("schema") or {}
        for k in ((sch.get("properties") or {})):
            fields.append(f"schema.properties.{k}.type")
        return self.store.all_evidence(t["source"], t["external_id"], fields)

    @staticmethod
    def _known_paths(t: dict) -> set:
        paths = set()
        for key, val in t.items():
            if key in ("events", "truth_label", "dirty_note", "dirty", "trap", "trap_note"):
                continue
            if isinstance(val, dict):
                paths |= set(flatten_paths(val, key).keys())
            else:
                paths.add(key)
        for k in ((t.get("schema") or {}).get("properties") or {}):
            paths.add(f"args.{k}")
            paths.add(f"schema.properties.{k}.type")
        return paths

    def _rules(self, t: dict, paths: set):
        """返回 (label, rule_path, primary_field, supporting_fields)，未命中返回 None。"""
        sch = t.get("schema") or {}
        err = t.get("error") or {}
        perm = t.get("permission") or {}
        code = err.get("code")
        lat, to = t.get("latency_ms"), t.get("timeout_ms")
        up = t.get("upstream_status")

        # R0：无失败短路（规则层，不调模型）
        if (t.get("status") == "ok" and err == {} and not perm.get("denied")
                and (up is None or (isinstance(up, int) and up < 400))
                and not (isinstance(lat, (int, float)) and isinstance(to, (int, float)) and lat >= to)
                and not sch.get("missing_fields") and not sch.get("unknown_fields")):
            return "OK", "R0:ok_short_circuit", "status", ["upstream_status", "latency_ms"]

        # R1：schema 结构化证据优先（error.code 只是补充）
        if (sch.get("missing_fields") or sch.get("unknown_fields")
                or sch.get("type_mismatch_field") or code in SCHEMA_CODES):
            if sch.get("missing_fields"):
                pf, sup = "schema.missing_fields", ["schema.required", "error.code"]
            elif sch.get("unknown_fields"):
                pf, sup = "schema.unknown_fields", ["schema.properties", "error.code"]
            elif sch.get("type_mismatch_field"):
                pf, sup = "schema.type_mismatch_field", ["error.code"]
            else:
                pf, sup = "error.code", ["schema.required"]
            return "SCHEMA_ERROR", "R1:schema_evidence", pf, sup

        # R2：参数错，必须能定位到具体参数名
        fld = err.get("field")
        if code in ARG_CODES and isinstance(fld, str) and fld.startswith("args.") and fld in paths:
            return "ARG_ERROR", "R2:arg_constraint", "error.code", ["error.field", "error.constraint", fld]

        # R3：超时，需同时有超时阈值证据与超时家族错误码
        if (isinstance(lat, (int, float)) and isinstance(to, (int, float)) and lat >= to
                and (code in TIMEOUT_CODES or t.get("status") == "timeout")):
            return "TIMEOUT", "R3:deadline_exceeded", "timeout_ms", ["latency_ms", "error.code", "status"]

        # R4：权限
        granted = perm.get("granted_scopes") or []
        req = perm.get("required_scope")
        if perm.get("denied") or (req and req not in granted) or code in PERM_CODES:
            pf = "permission.denied" if perm.get("denied") else "permission.granted_scopes"
            return "PERMISSION", "R4:policy_denied", pf, ["permission.required_scope", "error.code"]

        return None

    def attribute_trace(self, t: dict) -> dict:
        candidates = self._candidates(t)
        paths = self._known_paths(t)
        hit = self._rules(t, paths)
        model_output = None
        degraded = False

        if hit is not None:
            label, rule_path, pf, sup = hit
            primary = self.store.evidence_for(t["source"], t["external_id"], pf)
            supporting = [e for f in sup
                          if (e := self.store.evidence_for(t["source"], t["external_id"], f))]
            self.rule_hits[rule_path] = self.rule_hits.get(rule_path, 0) + 1
        else:
            self.model_used += 1
            call = self.model.classify(t, candidates)
            model_output = call["output"]
            ok, ev = self.model.validate(model_output, candidates, t)
            self.store.record_model_call(t["source"], t["external_id"],
                                         call["input"], model_output)
            if not ok:
                self.model.mismatches += 1
                self.model.degradations += 1
                degraded = True
                label = FALLBACK_LABEL
                ev = next((e for e in candidates if e["field_path"] == "error.code"),
                          candidates[0] if candidates else None)
            else:
                label = model_output["label"] if model_output["label"] in MODEL_LABELS else FALLBACK_LABEL
            rule_path = "M:stub_model" if not degraded else "M:stub_model+evidence_degrade"
            primary = ev
            supporting = [e for e in candidates if e is not ev][:2]

        assert label in LABELS, f"未判定/非法标签: {label}"
        evidence = {
            "evidence_id": primary["evidence_id"] if primary else "ev-none",
            "trace_id": t["trace_id"],
            "source": t["source"],
            "external_id": t["external_id"],
            "rule_path": rule_path,
            "primary": primary,
            "supporting": supporting,
            "model_output": model_output,
            "degraded": degraded,
        }
        return {"trace": t, "label": label, "rule_path": rule_path,
                "evidence": evidence, "model_called": hit is None}
