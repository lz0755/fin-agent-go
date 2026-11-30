# M3-T01 固定指标交接

运行 `make prepare`、`make probe-indicators` 可从真实 PostgreSQL 归档核对 30 个窗口。开发探针 `bin/capability compute-indicators deploy/replay.json DATASET_ID` 读取单个已归档快照，固定 Python 程序计算最后一根 K 线处的三个指标。Go 端在输出前复核哈希、Schema、时点和预热状态。[操作说明](../fixed-indicators.md) · [验收记录](../verification/M3-T01.md)

独立参考在实现前冻结。混合样本第 15 根的 Wilder RSI 为 70.46413502109705，第 21 根的布林带中轨为 45.5025，每周期波动率为 0.008736357860547661。已有 M1 回放样本包含 24 根小时 K 线，可直接使用其原始 DatasetID。[冻结输入](../../evals/fixtures/indicators-v1.json) · [参考答案](../../evals/fixtures/indicators-v1.expected.json)

M0、M1 独立离线工作包和 M2 十四项离线工作包已验证，M3 的 A16 为 PASS。完整 M0–M2 仍为 BLOCKED，真实模型、外部新闻录制和 Testnet 有界验收按负责人决定保留。完整 M3–M7 为 NOT_RUN。[里程碑](../milestones.md)

下一离线工作包为 M3-T02 固定容器作业契约。接入受控的 JobID、DatasetID、固定 tool_id、参数和期限，复用本包的数值程序、独立参考与结果校验器。按 A19、A21 验证正式作业的独占输入、权限与数据边界。本包计算使用 M1 的原始 JSON 字节；作业层评估 Parquet 传递时需保留原 DatasetID 和可核验的输入哈希。[M3 工作包与验收](../verification/M3.md)
