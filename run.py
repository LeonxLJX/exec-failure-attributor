"""
run.py —— 一键入口。

生成 500 条 trace -> append-only 落 sqlite -> 归因 + 修复建议 -> 真算评测
-> 5 种故障注入与不变量 -> 字节级重放一致性 -> Temporal 式 workflow 重放
-> 打印真实结果并写 results/。

用法：python run.py
仅 Python 标准库 + sqlite3，零 pip 依赖、零联网、零 API key，LLM 为本地确定性 stub。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

from traces import SEED, N_TRACES, LABELS, canonical_json, generate
from verify import (INJECTIONS, INJECTION_CN, check_invariants, correction_demo,
                    evaluate, inject, replay_consistency, run_pipeline,
                    workflow_replay_demo)
from repair import apply_repair

HERE = Path(__file__).resolve().parent
RESULTS = HERE / "results"
DB = RESULTS / "attribution.db"


def emit(lines: list, text: str = ""):
    lines.append(text)
    print(text)


def main() -> int:
    RESULTS.mkdir(parents=True, exist_ok=True)
    DB.unlink(missing_ok=True)  # 每次从头重建，保证可复现；raw_events 运行期仍只追加
    out = []

    emit(out, "=" * 78)
    emit(out, "执行失败归因器 exec-failure-attributor · 一键实跑")
    emit(out, f"seed={SEED}  n={N_TRACES}  python-stdlib+sqlite3  LLM=local-deterministic-stub")
    emit(out, "=" * 78)

    # 1. 生成
    traces = generate(N_TRACES, SEED)
    emit(out, f"\n[1] 生成合成 trace：{len(traces)} 条，幂等键 (source, external_id)")
    emit(out, f"    陷阱样本 {sum(1 for t in traces if t['trap'])} 条，"
              f"边界样本 {sum(1 for t in traces if t['boundary'])} 条，"
              f"脏数据 {sum(1 for t in traces if t['dirty'])} 条")

    # 2. 落库 + 归因 + 修复
    pipe = run_pipeline(traces, str(DB))
    emit(out, f"\n[2] append-only 落库 {DB.name}：{pipe['store'].counts()}")
    emit(out, f"    规则命中分布：{pipe['attributor'].rule_hits}")
    corr = correction_demo(pipe["store"], pipe["records"])
    emit(out, f"\n[2b] 修正靠追加演示 {corr['external_id']}："
              f"{corr['before']['label']} -> {corr['after']['label']}")
    emit(out, f"    attributions {corr['before']['attributions']}->{corr['after']['attributions']}，"
              f"raw_events {corr['before']['raw_events']}->{corr['after']['raw_events']}，"
              f"corrections {corr['before']['corrections']}->{corr['after']['corrections']}，"
              f"append_only_kept={corr['append_only_kept']}")

    # 3. 评测
    m = evaluate(pipe, traces)
    emit(out, "\n[3] 评测（混淆矩阵 / macro-F1 / recall 均由代码现算）")
    emit(out, "    混淆矩阵  行=真值 列=预测")
    width = max(len(x) for x in LABELS)
    emit(out, "    " + " " * (width + 2) + " ".join(f"{x[:7]:>7}" for x in LABELS))
    for i, lab in enumerate(LABELS):
        emit(out, f"    {lab:<{width}}  " + " ".join(f"{v:>7}" for v in m["confusion_matrix"][i]))
    emit(out, "\n    类别            precision  recall      f1   support  predicted")
    for lab in LABELS:
        p = m["per_class"][lab]
        emit(out, f"    {lab:<16}{p['precision']:>9.4f}{p['recall']:>9.4f}{p['f1']:>9.4f}"
                  f"{p['support']:>9}{p['predicted']:>10}")
    emit(out, f"    accuracy={m['accuracy']}  macro-F1={m['macro_f1']}  "
              f"5类失败macro-F1={m['failure_macro_f1']}")
    emit(out, f"    最差类 recall={m['worst_recall']} ({m['worst_recall_label']})")
    emit(out, f"    修复建议可执行性通过率={m['repair_executable_pass_rate']} "
              f"({m['repair_pass_count']}/{m['n_traces']})")
    if m["repair_fail_examples"]:
        emit(out, f"    未通过样例：{m['repair_fail_examples']}")
    emit(out, f"    归因分布 真值/预测：")
    for lab in LABELS:
        emit(out, f"      {lab:<16}{m['truth_distribution'][lab]:>4} / {m['attribution_distribution'][lab]:>4}")
    emit(out, "    Top 失败模式：")
    for x in m["top_failure_modes"]:
        emit(out, f"      {x['count']:>4}  {x['pattern']}")
    emit(out, f"    模型调用 {m['model_calls']}/{m['n_traces']}，占比={m['model_call_ratio']}；"
              f"证据不符降级={m['evidence_mismatch_degraded']}；"
              f"证据回放通过率={m['evidence_replay_pass_rate']} ({m['evidence_checked']} 片段)")
    emit(out, f"    每条 trace 有且只有一条归因：{m['exactly_one_attribution']}")

    # 修复建议真的能执行：展示一条
    demo = next(r for r in pipe["records"] if r["repair"]["action"] == "add_field")
    fixed = apply_repair(demo["trace"], demo["repair"])
    emit(out, f"    修复建议实例 {demo['trace']['trace_id']}：{canonical_json(demo['repair'])}")
    emit(out, f"      apply_repair 后 {demo['repair']['field']} = "
              f"{fixed['args'].get(demo['repair']['field'].split('.')[-1])!r}")

    # 4. 故障注入
    baseline = {r["trace"]["external_id"]: r["label"] for r in pipe["records"]}
    emit(out, "\n[4] 故障注入后的核心不变量（不成立即 ALARM）")
    emit(out, "    注入             输入数  唯一数  归因数  重复忽略  标签偏移  不变量")
    injections = {}
    for kind in INJECTIONS:
        batch = inject(traces, kind)
        p2 = run_pipeline(batch, ":memory:")
        inv = check_invariants(batch, p2)
        shift = sum(1 for r in p2["records"]
                    if baseline.get(r["trace"]["external_id"]) != r["label"])
        inv["label_shift"] = shift
        inv["cn"] = INJECTION_CN[kind]
        injections[kind] = inv
        flag = "PASS" if inv["ok"] else "ALARM"
        emit(out, f"    {INJECTION_CN[kind]:<16}{inv['raw_input_count']:>6}{inv['unique_traces']:>8}"
                  f"{inv['attributions']:>8}{inv['duplicate_ignored']:>10}{shift:>10}  {flag}")
        if inv["alarm"]:
            emit(out, f"      {inv['alarm']}")
        for k, v in inv["checks"].items():
            if not v:
                emit(out, f"      FAIL: {k}")
        p2["store"].close()

    # 5. 字节级重放一致性
    rep = replay_consistency(traces)
    emit(out, "\n[5] 同一批 trace 真跑两次，比对结果字节")
    emit(out, f"    run1 sha256={rep['hash_run1']} ({rep['bytes_run1']} bytes)")
    emit(out, f"    run2 sha256={rep['hash_run2']} ({rep['bytes_run2']} bytes)")
    emit(out, f"    byte_identical={rep['byte_identical']}  rows={rep['rows']}  "
              f"model_calls={rep['model_calls_run1']}/{rep['model_calls_run2']}")

    # 6. Temporal 式 workflow 重放
    wf = workflow_replay_demo()
    emit(out, "\n[6] Temporal 式 workflow 重放：失败重放后状态一致、副作用不重复")
    for i, r in enumerate(wf["runs"], 1):
        emit(out, f"    run{i}: executed={r['executed']} failed_at={r['failed_at']} "
                  f"effects={r['effects']} state_hash={r['fingerprint'][:16]}")
    emit(out, f"    历史事件 {wf['history_events']} 条（只追加）；检查={wf['checks']}")

    alarms = [k for k, v in injections.items() if not v["ok"]]
    ok = (m["exactly_one_attribution"] and rep["byte_identical"] and corr["append_only_kept"]
          and wf["ok"] and not alarms and pipe["model"].calls > 0)
    emit(out, "\n" + "=" * 78)
    emit(out, "总体结论：" + ("全部核心检查通过" if ok else "存在 ALARM，见上"))
    emit(out, "=" * 78)

    payload = {
        "seed": SEED,
        "metrics": m,
        "correction_demo": corr,
        "injections": injections,
        "replay": rep,
        "workflow_replay": wf,
        "overall_ok": ok,
    }
    (RESULTS / "metrics.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    (RESULTS / "run.log").write_text("\n".join(out) + "\n", encoding="utf-8")

    # 便于 README / 演示直接引用的一份 markdown 输出
    md = ["# 实跑输出（python run.py）", "", "```", *out, "```", "",
          f"指标 JSON：`results/metrics.json`；事件库：`results/attribution.db`", ""]
    (RESULTS / "run_output.md").write_text("\n".join(md), encoding="utf-8")
    pipe["store"].close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
