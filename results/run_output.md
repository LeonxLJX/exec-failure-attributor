# 实跑输出（python run.py）

```
==============================================================================
执行失败归因器 exec-failure-attributor · 一键实跑
seed=20261214  n=500  python-stdlib+sqlite3  LLM=local-deterministic-stub
==============================================================================

[1] 生成合成 trace：500 条，幂等键 (source, external_id)
    陷阱样本 76 条，边界样本 51 条，脏数据 45 条

[2] append-only 落库 attribution.db：{'raw_events': 2500, 'attributions': 500, 'duplicate_ignored': 0, 'model_calls': 123, 'corrections': 0}
    规则命中分布：{'R0:ok_short_circuit': 87, 'R4:policy_denied': 60, 'R3:deadline_exceeded': 70, 'R1:schema_evidence': 80, 'R2:arg_constraint': 80}

[2b] 修正靠追加演示 ext-00344：UNATTRIBUTABLE -> DOWNSTREAM_5XX
    attributions 500->500，raw_events 2500->2500，corrections 0->1，append_only_kept=True

[3] 评测（混淆矩阵 / macro-F1 / recall 均由代码现算）
    混淆矩阵  行=真值 列=预测
                         OK SCHEMA_ ARG_ERR TIMEOUT PERMISS DOWNSTR UNATTRI
    OK                   87       0       0       0       0       0       3
    SCHEMA_ERROR          0      80       0       0       0       0       0
    ARG_ERROR             0       0      80       0       0       0       0
    TIMEOUT               0       0       0      70       0       0       0
    PERMISSION            0       0       0       0      60       0       0
    DOWNSTREAM_5XX        0       0       0       0       0      78       2
    UNATTRIBUTABLE        0       0       0       0       0       0      40

    类别            precision  recall      f1   support  predicted
    OK                 1.0000   0.9667   0.9831       90        87
    SCHEMA_ERROR       1.0000   1.0000   1.0000       80        80
    ARG_ERROR          1.0000   1.0000   1.0000       80        80
    TIMEOUT            1.0000   1.0000   1.0000       70        70
    PERMISSION         1.0000   1.0000   1.0000       60        60
    DOWNSTREAM_5XX     1.0000   0.9750   0.9873       80        78
    UNATTRIBUTABLE     0.8889   1.0000   0.9412       40        45
    accuracy=0.99  macro-F1=0.9874  5类失败macro-F1=0.9975
    最差类 recall=0.9667 (OK)
    修复建议可执行性通过率=0.986 (493/500)
    未通过样例：[{'trace_id': 'tr-00043', 'reason': '缺少具体字段名/参数名'}, {'trace_id': 'tr-00052', 'reason': '缺少具体字段名/参数名'}, {'trace_id': 'tr-00060', 'reason': '缺少具体字段名/参数名'}, {'trace_id': 'tr-00161', 'reason': 'field=error.code 无法在原始 trace 字段中定位'}, {'trace_id': 'tr-00203', 'reason': '缺少具体字段名/参数名'}]
    归因分布 真值/预测：
      OK                90 /   87
      SCHEMA_ERROR      80 /   80
      ARG_ERROR         80 /   80
      TIMEOUT           70 /   70
      PERMISSION        60 /   60
      DOWNSTREAM_5XX    80 /   78
      UNATTRIBUTABLE    40 /   45
    Top 失败模式：
        18  sandbox/ARG_INVALID_FORMAT -> ARG_ERROR
        17  crawl/ARG_INVALID_FORMAT -> ARG_ERROR
        13  sandbox/ARG_OUT_OF_RANGE -> ARG_ERROR
        12  crawl/ARG_OUT_OF_RANGE -> ARG_ERROR
        12  crawl/SCOPE_MISSING -> PERMISSION
    模型调用 123/500，占比=0.246；证据不符降级=6；证据回放通过率=1.0 (1600 片段)
    每条 trace 有且只有一条归因：True
    修复建议实例 tr-00013：{"action":"add_field","evidence_id":"ev-ext-00013-schema-missing_fields","expected_effect":"args.query 补齐后通过 schema.required 校验","field":"args.query","reason":"schema.missing_fields=[query]，给 args.query 补上默认值 ''","value":""}
      apply_repair 后 args.query = ''

[4] 故障注入后的核心不变量（不成立即 ALARM）
    注入             输入数  唯一数  归因数  重复忽略  标签偏移  不变量
    重复上报               540     500     500       200         0  PASS
    乱序到达               500     500     500         0         0  PASS
    trace 截断           500     500     500         0         5  PASS
    时钟跳变               500     500     500         0         0  PASS
    模拟下游 500           500     500     500         0        30  PASS

[5] 同一批 trace 真跑两次，比对结果字节
    run1 sha256=63ec61d34f8d68f88e211205b6aa67087457c241f5b541cffbd69fcf8978f5d8 (1310520 bytes)
    run2 sha256=63ec61d34f8d68f88e211205b6aa67087457c241f5b541cffbd69fcf8978f5d8 (1310520 bytes)
    byte_identical=True  rows=500  model_calls=123/123

[6] Temporal 式 workflow 重放：失败重放后状态一致、副作用不重复
    run1: executed=['fetch_input', 'charge_quota'] failed_at=call_sandbox effects={'charge_quota': 1} state_hash=4e01b6603b5b0b33
    run2: executed=['call_sandbox', 'write_result'] failed_at=None effects={'charge_quota': 1, 'write_result': 1} state_hash=a3f31fe6893da996
    run3: executed=[] failed_at=None effects={'charge_quota': 1, 'write_result': 1} state_hash=a3f31fe6893da996
    历史事件 5 条（只追加）；检查={'首次在 call_sandbox 失败': True, '重放补齐剩余步骤': True, '重放后状态一致': True, '副作用不重复': True, '历史只追加': True}

==============================================================================
总体结论：全部核心检查通过
==============================================================================
```

指标 JSON：`results/metrics.json`；事件库：`results/attribution.db`
