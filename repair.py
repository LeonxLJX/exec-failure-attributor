"""
repair.py —— 具体修复建议 + 可执行性校验。

每条建议必须指向一个具体字段名 / 参数名（field 路径），并带可执行的 value。
validate_repair() 会真的把建议施加到 trace 副本上（apply_repair）来验证"可执行"，
而不是只做字符串检查；泛话（"请检查配置"）直接判失败。
"""
from __future__ import annotations

import copy
import re

from attribute import Attributor

ACTIONS = {
    "no_op", "add_field", "remove_field", "coerce_type", "set_field",
    "increase_param", "grant_scope", "retry_upstream", "escalate",
}
VALUE_REQUIRED = {"add_field", "coerce_type", "set_field", "increase_param",
                  "grant_scope", "retry_upstream", "escalate"}
MUTATING = {"add_field", "remove_field", "coerce_type", "set_field",
            "increase_param", "grant_scope"}

# 没有具体字段名的空话，一律判不可执行
VAGUE_PHRASES = [
    "请检查", "检查配置", "联系管理员", "稍后重试", "视情况", "可能需要",
    "建议确认", "排查一下", "看看是不是", "check config", "please check",
    "try again later", "contact admin",
]
PATH_TOKEN = re.compile(r"[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)+")


def _get_path(obj: dict, path: str):
    cur = obj
    parts = path.split(".")
    for p in parts[:-1]:
        if not isinstance(cur, dict) or p not in cur:
            return None
        cur = cur[p]
    return cur.get(parts[-1]) if isinstance(cur, dict) else None


def _set_path(obj: dict, path: str, value):
    cur = obj
    parts = path.split(".")
    for p in parts[:-1]:
        if p not in cur or not isinstance(cur[p], dict):
            cur[p] = {}
        cur = cur[p]
    cur[parts[-1]] = value


def _del_path(obj: dict, path: str):
    cur = obj
    parts = path.split(".")
    for p in parts[:-1]:
        if not isinstance(cur, dict) or p not in cur:
            return
        cur = cur[p]
    if isinstance(cur, dict):
        cur.pop(parts[-1], None)


def apply_repair(trace: dict, repair: dict) -> dict:
    """真的把建议施加到 trace 副本上，返回修复后的 trace。"""
    out = copy.deepcopy(trace)
    action, field = repair.get("action"), repair.get("field")
    value = repair.get("value")
    if action in ("add_field", "coerce_type", "set_field", "increase_param", "grant_scope") and field:
        _set_path(out, field, value)
    elif action == "remove_field" and field:
        _del_path(out, field)
    elif action == "retry_upstream" and field:
        # 模拟重试成功：把上游状态改回 200（只作用在副本上，不改 append-only 原文）
        if field == "upstream_status":
            _set_path(out, "upstream_status", 200)
    return out


def _default_for(prop: dict, name: str):
    typ = prop.get("type")
    if "min" in prop and "max" in prop:
        return min(prop["max"], max(prop["min"], 1))
    if prop.get("enum"):
        return prop["enum"][0]
    if typ == "boolean":
        return False
    if typ == "integer":
        return 1
    if prop.get("format") == "uri":
        return "https://example.com/docs/a"
    return "python main.py" if name == "cmd" else ""


def make_repair(label: str, trace: dict, evidence: dict) -> dict:
    sch = trace.get("schema") or {}
    err = trace.get("error") or {}
    perm = trace.get("permission") or {}
    props = sch.get("properties") or {}
    primary = evidence.get("primary") or {}

    def base(action, field, value, reason, effect):
        return {"action": action, "field": field, "value": value,
                "reason": reason, "expected_effect": effect,
                "evidence_id": evidence.get("evidence_id", "ev-none")}

    if label == "OK":
        return base("no_op", "status", None,
                    "status=ok 且 args 全部满足 schema.required，无需改动",
                    "保持本次调用不变")

    if not sch:  # 极脏样本：拿不到可定位字段，故意产不出可执行建议（真实缺陷）
        return base("escalate", "", None,
                    "schema 整块缺失，缺少可定位字段",
                    "需人工补齐 schema.required")

    if label == "SCHEMA_ERROR":
        if sch.get("missing_fields"):
            name = sch["missing_fields"][0]
            field, value = f"args.{name}", _default_for(props.get(name, {}), name)
            return base("add_field", field, value,
                        f"schema.missing_fields=[{name}]，给 {field} 补上默认值 {value!r}",
                        f"{field} 补齐后通过 schema.required 校验")
        if sch.get("unknown_fields"):
            name = sch["unknown_fields"][0]
            field = f"args.{name}"
            return base("remove_field", field, None,
                        f"schema.unknown_fields=[{name}]，从 {field} 删除未声明参数",
                        "args 不再出现 schema.properties 之外的键")
        fld = sch.get("type_mismatch_field") or "error.code"
        name = fld.split(".")[-1]
        value = _default_for(props.get(name, {}), name)
        return base("coerce_type", fld if fld.startswith("args.") else f"args.{name}", value,
                    f"schema.type_mismatch_field={fld}，把 {fld} 强转为 "
                    f"{props.get(name, {}).get('type', 'string')} 并取值 {value!r}",
                    "类型与 schema.properties 一致")

    if label == "ARG_ERROR":
        field = err.get("field") or "error.field"
        name = field.split(".")[-1]
        value = _default_for(props.get(name, {}), name)
        cons = err.get("constraint", "")
        return base("set_field", field, value,
                    f"{field} 违反 {err.get('code')} 的约束 {cons}，改为合法值 {value!r}",
                    f"{field} 落回 schema.properties.{name} 的合法域")

    if label == "TIMEOUT":
        lat = trace.get("latency_ms") or 0
        to = trace.get("timeout_ms") or 0
        new_to = max(int(to) * 2, int(lat) + 2000)
        return base("increase_param", "timeout_ms", new_to,
                    f"latency_ms={lat} >= timeout_ms={to}，把 timeout_ms 提到 {new_to}"
                    "（或缩小 args.timeout_ms 对应的任务分片）",
                    "deadline 大于实际 latency，不再触发 R3")

    if label == "PERMISSION":
        req = perm.get("required_scope") or "unknown:execute"
        if perm.get("denied"):
            return base("set_field", "permission.denied", False,
                        f"permission.denied=True 直接拒绝调用，把 permission.denied 置为 False，"
                        f"并确认 permission.granted_scopes 含 {req}",
                        "策略校验放行，不再触发 R4")
        granted = list(perm.get("granted_scopes") or [])
        if req not in granted:
            granted.append(req)
        return base("grant_scope", "permission.granted_scopes", granted,
                    f"permission.required_scope={req} 不在 permission.granted_scopes，追加该 scope",
                    "策略校验放行，不再触发 R4")

    if label == "DOWNSTREAM_5XX":
        return base("retry_upstream", "upstream_status", 200,
                    f"upstream_status={trace.get('upstream_status')} 且 error.code={err.get('code')}，"
                    "对 retry_policy.max_retries / retry_policy.backoff_ms 做退避重试，"
                    "或把 args.url 切到备用上游端点",
                    "退避后 upstream_status 回到 2xx")

    # UNATTRIBUTABLE：也要给具体的补字段动作，不能写"请检查配置"
    return base("escalate", "error.code", err.get("code") or "UNKNOWN_INTERNAL",
                "error.code 与 upstream_status / timeout_ms / permission.granted_scopes "
                "均无法互证，需在 trace.events 补 upstream_status 与 error.constraint 后重跑",
                "补齐证据后由 M:stub_model 重新判定")


def validate_repair(repair: dict, trace: dict):
    """返回 (是否通过, 失败原因)。真执行 apply_repair，杜绝"看起来像建议"的空话。"""
    if not isinstance(repair, dict):
        return False, "建议不是 dict"
    action = repair.get("action")
    if action not in ACTIONS:
        return False, f"未知 action: {action}"
    field = repair.get("field")
    if not isinstance(field, str) or not field:
        return False, "缺少具体字段名/参数名"
    known = Attributor._known_paths(trace)
    if field not in known:
        return False, f"field={field} 无法在原始 trace 字段中定位"
    if action in VALUE_REQUIRED and repair.get("value") is None:
        return False, "缺少可执行 value"
    reason = repair.get("reason", "")
    if not isinstance(reason, str) or len(reason) < 10:
        return False, "reason 太短"
    for phrase in VAGUE_PHRASES:
        if phrase in reason:
            return False, f"reason 含泛话: {phrase}"
    # 必须出现具体字段路径或具体字段名（不能只讲原则）
    if not PATH_TOKEN.search(reason) and field.split(".")[-1] not in reason:
        return False, "reason 未指向具体字段/参数名"
    if action in MUTATING:
        before = _get_path(trace, field)
        after = apply_repair(trace, repair)
        if _get_path(after, field) == before and action != "remove_field":
            return False, "apply_repair 未产生字段变化"
        if action == "remove_field" and field.startswith("args.") and _get_path(after, field) is not None:
            return False, "remove_field 未删除目标参数"
    return True, "ok"
