# 运行情报与反方双 Agent 研究

`run-dual-research` 在一次回放研究内并发运行情报和反方两个 Eino 节点。情报分支整理事件、来源与不确定性，反方分支寻找反证及假设失效的条件。两者收到同一组已绑定的报价、K 线、账户和固定指标，可以在各自权限及共享预算内补查证据。[运行实现](../internal/research/dual_agent.go) · [冻结示例](../evals/fixtures/dual-agent-disagreement-v1.json)

## 复现一次方向分歧

使用 Go 1.27.4 和能强制执行固定计算资源限制的 Docker。按 README 设置本机演示数据库的 `FIN_DATABASE_URL`，在仓库根目录准备应用，以全新演示账户导入夹具。[数据库启动](../README.md#查看第一份回放) · [计算执行器要求](compute-jobs.md)

```sh
make prepare build
bin/fin-agent -config deploy/replay.json migrate
bin/fin-agent -config deploy/replay.json import-fixture evals/fixtures/replay-v1.json
bin/compute-executor -config deploy/replay.json -runtime-dir ./var/replay/compute
```

让执行器保持运行。在另一终端使用同一数据库，给双 Agent 样例分配运行编号 `dual-demo`。

```sh
dual_scope=$(mktemp)
python3 - "$dual_scope" <<'PY'
import json
import sys
from pathlib import Path

scope = json.loads(Path("deploy/research-replay.json").read_text())
scope["run_id"] = "dual-demo"
Path(sys.argv[1]).write_text(json.dumps(scope))
PY
bin/fin-agent -config deploy/replay.json run-dual-research \
  "$dual_scope" deploy/research-budget.json \
  evals/fixtures/dual-agent-disagreement-v1.json "$PWD/var/replay/compute/executor.sock"
bin/fin-agent -config deploy/replay.json research-report dual-demo
rm -f "$dual_scope"
```

在共同证据完备时，`intel` 给出 `BUY`，引用一篇标记为 `RECONSTRUCTED` 的归档新闻和末根收盘价。`counter` 给出 `NO_ACTION`，记录卖一价及缺少独立确认的理由。汇总报告为 `COMPLETED / VERIFIED / NO_ACTION`，`synthesis.eligibility_reason` 为 `BRANCH_DISAGREEMENT`。两路合计 4 次固定模型调用和 6 次工具调用，其中 4 次为共享读取、2 次为分支补查。夹具用量为 320 个输入和 80 个输出 Token，演示成本为 560,000 纳美元，外部模型费用为 0。重复提交完全相同的绑定、预算和模型文件可以查回原记录。[单 Agent 对照样本](verification/M4-T04.md)

若两路给出相同买卖方向且报告允许预检，可以输入拟议金额，用 `prepare-research-approval` 生成业务确认卡。手册提供同向的冻结响应、有效报价要求以及按提案版本恢复研究的命令。[研究审批运行手册](research-approvals.md)

## 阅读报告

| 字段 | 含义 |
| --- | --- |
| `observations` | 两个分支都收到的共享观察。服务端在已绑定的窗口中选择根数最多的一份，固定指标只计算一次。行情、账户或指标缺失会在调用记录和汇总中标记。 |
| `branches` | 按情报、反方顺序展示各分支的状态、时间、原因、核验后的观点、引用、数值、警告、缺失项与补充观察。工具调用编号属于各自的模型对话。定位分支数值时用角色和调用编号，`shared-*` 指向共享观察。 |
| `synthesis` | `agreed_action` 表示相同方向，`disagreement` 保留不同方向的角色、动作和摘要。`missing` 记录关键缺口，`optional_missing` 记录可选来源的缺失或超时。 |
| `eligible_for_proposal_precheck` | 位于 `synthesis`。只有整次运行已完成，共同报价、账户、已收盘窗口及同窗口的有效指标齐备，两路都通过核验且同意 `BUY` 或 `SELL`，此字段才为 `true`。它表示可以进入业务预检。提案创建、审批和发送沿用业务服务各自的检查。 |
| `calls`、`totals` | 按 `shared`、`intel`、`counter` 显示调用归属。研究使用一个会话槽和一本 Token、调用次数、UTC 日月成本账。共享读取计入整次研究的工具额度，两个子 Agent 各受自己的调用上限约束。两路合计最多一次格式修复。确定性汇总器不消耗模型调用。 |

两路中的任一路失败时，已完成分支与费用仍可读取，顶层结论为空。证据不足的运行可返回 `INSUFFICIENT_EVIDENCE / NO_ACTION`。如果可选新闻来源超时，简报标出缺口，另一分支继续完成。整体取消、期限或共享预算耗尽会停止后续调用。回读时若原计算作业被隔离或归档失去核验依据，报告会撤回提案预检资格。[汇总规则](../internal/research/record/synthesis.go) · [共享预算](single-agent.md#预算和费用)

## 进度、取消与重试

`research-run dual-demo` 读取原始研究记录，`cancel-research dual-demo` 取消正在执行的研究。认证读服务沿用 `GET /api/research-runs/dual-demo` 和 `/events`。客户端按 `Last-Event-ID` 续传。`branch` 事件含 `actor` 和分支状态，模型及工具的预留和结算也标明所属角色。工作进程中断后，状态读取会核对已释放的数据库会话锁，将尚未结算的调用记为 `UNKNOWN`，按原预留量计费并保留已完成的分支。[API 和 SSE 示例](research-reports.md#读取状态与续传) · [迁移 024](../migrations/024_dual_research.sql)

`make test-dual-agent` 从真实 CLI、PostgreSQL、HTTP 和固定计算容器复验本包。`GOFLAGS='-race -p=4' make test-dual-agent` 为同一流程启用 Go 竞态检测。[逐项验收](verification/M5-T01.md)
