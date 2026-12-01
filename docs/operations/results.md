# 回放实测结果与待验条件

## 已测结果

以下数值来自已归档的 Linux/amd64、Go 1.27.4 离线运行。研究使用冻结行情、新闻和模型响应。表中订单来自独立模拟交易所。每行有自己的负载和分母。

| 场景 | 实际观测 | 复现入口与证据 |
| --- | --- | --- |
| 冻结回归矩阵 | A01–A26 全部通过。M7-T02 最终提交上有 213 个顶层测试及 436 个子测试通过，跳过 0 项。 | `make test-matrix`。[矩阵与原始事件](../verification/M6-T01.md) · [M7 复跑](https://github.com/lz0755/fin-agent-go/actions/runs/46505268129) |
| 研究语料与对照 | 18 个事件、24 份研究快照、30 份来源诱导样本。冻结集含新闻的读法下，单 Agent 完成/降级/失败 8/3/4，双 Agent 为 8/5/2，各 15 例。对应模拟费用分别为 0.003177 和 0.006907 美元，外部实付为 0。 | `make test-corpus`、`make test-agent-comparison`。[语料含失败例](../verification/M6-T02.md) · [对照分母、价格与原始报告](../verification/M6-T03.md) |
| 研究和订单时延 | 96 次研究中完成 48 次，这 48 次受理到终态 P50/P90 为 426/438 ms。15 个独立订单窗口内，3 笔查回后成交的 UNKNOWN 解决耗时 P50/P90 为 3,013.78/3,014.19 ms。关窗时另有 3 笔仍 UNKNOWN、3 笔仍挂单，各保留 60.06 USDT。 | `make test-performance`。[时钟定义、失败原因与原始事件](../verification/M6-T04.md) |
| 计算资源 | 121 次独立作业，1 次清理失败经复查恢复，最终遗留容器和输入均为 0。119 次作业有内存采样，最高观察值为 1,040,003,072 字节。该主机未提供内核内存峰值。 | `make test-performance`。[分组测量与缺失值](../verification/M6-T04.md) |
| 安装及隔离恢复 | 旧库从 024 升至 025。真实转储连同两份快照恢复，旧 READY 保留原订单号和 60.06 USDT 预留。原发送端实际提交 1 次，恢复端提交 0 次。 | `make test-install-recovery`。[逐项结果与备份摘要](../verification/M7-T01.md) |
| 60 秒运行 | 最终提交常规/竞态复跑分别为 60.002/60.005 秒，各 31 个样本。模拟费用 0.004981 美元，实付 0。1 笔限价单断线期间成交 0.0005 BTC，手续费 0.03 USDT，余量撤销。3 个作业均已清理。 | `make test-bounded-run`。[冻结协议、首跑及失败记录](../verification/M7-T02.md) · [最终常规与竞态工件](https://github.com/lz0755/fin-agent-go/actions/runs/46505268129) |

当前回放交易使用现货限价 GTC 委托，持仓退出由操作员人工减仓。计划列为后续范围的能力包括实盘、第二 Broker、自动止损、任意代码执行和容器 Warm Pool。[项目范围](../project-plan.md) · [提案契约](../proposal-contract.md)

## 待验条件

| 当前状态 | 仍需取得的证据 |
| --- | --- |
| 真实模型与费用保留 | 确定实际端点、模型版本和费用上限，在同一配置核验工具调用、结构化报告、usage 与真实支付。当前运行入口使用本地模型夹具，冻结结果只衡量这些工程场景。[单 Agent 状态](../verification/M4.md) |
| 真实新闻与 Testnet 保留 | 新闻需要有首次观察时间、来源、哈希和许可范围的真实录制。Testnet 需要指定账户的只读核验，再按单独授权的范围验收受理、查单、成交或撤单。回放账户与外部账户分别记账。[数据状态](../verification/M1.md) · [交易状态](../verification/M2.md) |
| 独立研究评阅 0/24 | 24 份候选输入及自动重放均已归档，逐份独立人工签核仍为空。复核人可按原快照和评阅表复查时点、支持证据与处置意见。[原始评阅表](../../evals/reviews/research-corpus-v1.csv) · [语料验收](../verification/M6-T02.md) |
| 主机缺少容器限额 | 在缺少有效 cgroup 委派的环境，固定计算返回 `JOB_ISOLATION_UNAVAILABLE`，完整研究可能为证据不足。需要可实际强制 CPU、内存、swap 和 PID 限额的 Docker。归档同时保留受控主机的通过记录与 rootless 主机的失败记录。[计算约束](../compute-jobs.md) · [有界运行失败记录](../verification/M7-T02.md) |
| 离线版已归档，完整 Gate M7 为 BLOCKED | `offline-v1` 固定源码、历史升级基线、快照目录和五项原生 CI 工件。真实模型质量、市场收益及长期稳定性仍缺少相应观测。[离线交付版](../../releases/offline-v1/README.md) · [最终决定](../../releases/offline-v1/GATES.md) |
