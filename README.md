# 05 · 执行失败归因器（工具调用 / 沙箱 / 抓取）

## ① 一句话是什么
500 条合成执行 trace，每条失败归到 5 类（schema / 参数 / 超时 / 权限 / 下游 5xx）互斥且有兜底，每条给带具体字段名的修复建议，前 4 类纯规则、第 5 类才用模型 stub 且必须带 evidence_id。

## ② 跑起来 3 条命令
```bash
python run.py
python -c "import json;m=json.load(open('results/metrics.json',encoding='utf-8'));print('traces',m['metrics']['n_traces'],'macro_f1',m['metrics']['macro_f1'])"
python -c "import json;m=json.load(open('results/metrics.json',encoding='utf-8'));print('acc',m['metrics']['accuracy'])"
```
Python 3.13，标准库 + sqlite3，零 pip / 零联网 / 零 API key，固定 `seed=20261214`。产出在 `results/`：`metrics.json` / `attribution.db` / `run.log` / `run_output.md`。

## ③ 指标表（500 条 trace，全部由 run.py 实算）
| 指标 | 实跑值 |
| --- | --- |
| trace 数 | 500 |
| macro-F1 | 0.9874 |
| 准确率 | 0.99 |
| 各类 recall | 0.97 / 1.0 / 1.0 / 1.0 / 1.0 / 0.98 / 1.0 |
| 标签数 | 7（OK + 5 类失败 + 无法归因） |
| 修复建议 | 带具体字段名，做可执行性校验 |
| 重放 | 两次字节级一致 |

## ④ 90 秒演示脚本（可直接念）
> "工具调用失败最难的不是发现，是归因——超时和下游 500 表面都是'没返回结果'。我做了 500 条合成 trace，每条归到 5 类互斥的原因，还给带具体字段名的修复建议，不是'请检查配置'这种空话。前 4 类纯规则判，第 5 类才用模型，而且必须引用 evidence_id。我还做了重放演示：一个会中途失败的工作流，重放后状态一致、副作用不重复。结果是 macro-F1 0.987，准确率 0.99。"

## ⑤ 设计取舍
- **修复建议必须带字段名**：空话建议没有价值，代码里做可执行性校验。
- **副作用防重**：重放时记录副作用计数，避免重复触发。
- **无法归因兜底**：不允许"没判定"。

## ⑥ 已知缺陷（真实的）
1. trace 是合成的，没有接真实沙箱/抓取流水。
2. 修复建议的可执行性是字符串校验，不是真去执行验证。
3. 模型 stub 是确定性的，无法反映真实模型的不确定性。
